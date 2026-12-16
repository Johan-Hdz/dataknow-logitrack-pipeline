"""Genera los tres pipelines de orquestación de Data Factory (Fase 4).

- pl_maestro_logitrack: el DAG. Bronze → Validar_Volumen → Silver → Gold → Pruebas_Calidad →
  Resumen_Diario; cada tarea empieza solo si la anterior terminó bien.
- pl_tarea_bronze y pl_tarea_databricks: ejecutan una tarea con reintentos de espera exponencial.
  La política `retry` de Data Factory solo admite un intervalo fijo entre intentos; por eso la
  espera creciente se construye con Until + Wait.

Como en Bronze, este script es la versión legible y el JSON es lo que Terraform despliega
(infra/orquestacion.tf). Los marcadores ${job_...} del maestro los sustituye Terraform por el id
de cada job de Databricks.

Uso (desde la raíz del repositorio):
    python orchestration/generar_pipelines.py
"""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
SALIDA = Path(__file__).with_name("pipelines")

_spec = importlib.util.spec_from_file_location(
    "generar_bronze", RAIZ / "pipelines" / "bronze" / "generar_pipeline.py"
)
bronze = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bronze)
expr, dataset, depende, politica = bronze.expr, bronze.dataset, bronze.depende, bronze.politica

MAESTRO = "pl_maestro_logitrack"

# Espera antes de cada reintento: 60 s × 2^n. Tres esperas = 1 intento inicial + 3 reintentos.
ESPERAS_S = [60 * 2**n for n in range(3)]

# Errores de Azure SQL que se repetirían en cada intento: no se reintentan
ERRORES_DEFINITIVOS = [
    "Invalid object name",
    "Invalid column name",
    "permission was denied",
]


# ---------------------------------------------------------------------------------------------
# Tarea con reintentos y espera exponencial
# ---------------------------------------------------------------------------------------------

P = "pipeline().parameters"
N_INTENTOS = "length(variables('intentos'))"
# Se deja de intentar si la tarea terminó bien, si el error es definitivo o si no quedan esperas
SIN_ESPERAS = f"greater({N_INTENTOS}, length({P}.esperas_s))"
TERMINAR = f"or(not(equals(variables('resultado'), 'ERROR')), {SIN_ESPERAS})"
# Índice de la espera del intento actual, acotado para que nunca salga del arreglo
INDICE_ESPERA = f"min(sub({N_INTENTOS}, 1), sub(length({P}.esperas_s), 1))"


def asignar(nombre: str, variable: str, valor: str, despues_de: str, agregar=False) -> dict:
    return {
        "name": nombre,
        "type": "AppendVariable" if agregar else "SetVariable",
        # Completed: se evalúa tanto si la actividad anterior terminó bien como si falló. Así el
        # error queda "atrapado" en la iteración y el Until puede decidir si reintenta.
        "dependsOn": [depende(despues_de, "Completed")],
        "userProperties": [],
        **({} if agregar else {"policy": {"secureOutput": False, "secureInput": False}}),
        "typeProperties": {"variableName": variable, "value": expr(valor)},
    }


def tarea_con_reintentos(
    nombre: str,
    descripcion: str,
    parametros: dict,
    ejecutar: list[dict],
    error_definitivo: str,
    mensaje: str,
) -> dict:
    """Pipeline hijo: ejecuta `ejecutar` hasta que termine bien o se agoten los intentos.

    - `error_definitivo`: expresión verdadera si no tiene sentido reintentar.
    - `mensaje`: expresión con el detalle del error.
    """
    principal, ultima = ejecutar[0]["name"], ejecutar[-1]["name"]
    correcto = f"equals(activity('{principal}').Status, 'Succeeded')"
    return {
        "name": nombre,
        "properties": {
            "description": descripcion,
            "folder": {"name": "orquestacion"},
            "annotations": ["fase4", "orquestacion"],
            "parameters": {
                "capa": {"type": "string"},
                "tarea": {"type": "string"},
                "id_lote": {"type": "string"},
                "esperas_s": {"type": "array", "defaultValue": ESPERAS_S},
                **parametros,
            },
            "variables": {
                "intentos": {"type": "Array"},
                "resultado": {"type": "String"},
                "detalle": {"type": "String"},
            },
            "activities": [
                {
                    "name": "Reintentar_Con_Espera",
                    "type": "Until",
                    "dependsOn": [],
                    "userProperties": [],
                    "typeProperties": {
                        "expression": expr(f"@{TERMINAR}"),
                        "timeout": "0.06:00:00",
                        "activities": [
                            *ejecutar,
                            asignar(
                                "Guardar_Resultado",
                                "resultado",
                                f"@if({correcto}, 'OK', "
                                f"if({error_definitivo}, 'ERROR_DEFINITIVO', 'ERROR'))",
                                ultima,
                            ),
                            asignar(
                                "Guardar_Detalle",
                                "detalle",
                                f"@if({correcto}, '', {mensaje})",
                                "Guardar_Resultado",
                            ),
                            # Un arreglo hace de contador: en Data Factory una variable no puede
                            # referirse a sí misma, así que no existe "intento = intento + 1"
                            asignar(
                                "Contar_Intento",
                                "intentos",
                                "@concat(utcNow(), ' ', variables('resultado'))",
                                "Guardar_Detalle",
                                agregar=True,
                            ),
                            {
                                "name": "Espera_Exponencial",
                                "type": "Wait",
                                "dependsOn": [depende("Contar_Intento", "Succeeded")],
                                "userProperties": [],
                                "typeProperties": {
                                    "waitTimeInSeconds": expr(
                                        f"@if({TERMINAR}, 1, {P}.esperas_s[{INDICE_ESPERA}])"
                                    )
                                },
                            },
                        ],
                    },
                },
                {
                    "name": "Si_Fallo",
                    "type": "IfCondition",
                    "dependsOn": [depende("Reintentar_Con_Espera", "Succeeded")],
                    "userProperties": [],
                    "typeProperties": {
                        "expression": expr("@not(equals(variables('resultado'), 'OK'))"),
                        "ifTrueActivities": [
                            {
                                "name": "Fallar_Tarea",
                                "type": "Fail",
                                "dependsOn": [],
                                "userProperties": [],
                                # Formato que lee monitoreo/alerta_fallo.kql
                                "typeProperties": {
                                    "message": expr(
                                        f"@concat('[dag={MAESTRO}][capa=', {P}.capa, "
                                        f"'][tarea=', {P}.tarea, '][lote=', {P}.id_lote, "
                                        f"'][intentos=', string({N_INTENTOS}), '] ', "
                                        "substring(variables('detalle'), 0, "
                                        "min(length(variables('detalle')), 900)))"
                                    ),
                                    "errorCode": "TAREA_FALLIDA",
                                },
                            }
                        ],
                    },
                },
            ],
        },
    }


# ---------------------------------------------------------------------------------------------
# Bronze: ejecuta pl_bronze_ingesta
# ---------------------------------------------------------------------------------------------

ERROR_BRONZE = "coalesce(activity('Ejecutar_Bronze')?.error?.message, 'sin detalle')"


def alguno(condiciones: list[str]) -> str:
    """or() de Data Factory solo acepta dos argumentos: se anidan."""
    resultado = condiciones[-1]
    for condicion in reversed(condiciones[:-1]):
        resultado = f"or({condicion}, {resultado})"
    return resultado


PL_TAREA_BRONZE = tarea_con_reintentos(
    "pl_tarea_bronze",
    "Ejecuta pl_bronze_ingesta con hasta 3 reintentos y espera exponencial. Reintentar es "
    "seguro: las tablas ya copiadas quedan en SIN_CAMBIOS y solo se repite la ventana que falló.",
    {"tablas": {"type": "array"}},
    [
        {
            "name": "Ejecutar_Bronze",
            "type": "ExecutePipeline",
            "dependsOn": [],
            "policy": {"secureInput": False},
            "userProperties": [],
            "typeProperties": {
                "pipeline": {"referenceName": "pl_bronze_ingesta", "type": "PipelineReference"},
                "waitOnCompletion": True,
                "parameters": {
                    "tablas": expr(f"@{P}.tablas"),
                    "id_lote_maestro": expr(f"@{P}.id_lote"),
                },
            },
        }
    ],
    alguno([f"contains({ERROR_BRONZE}, '{texto}')" for texto in ERRORES_DEFINITIVOS]),
    ERROR_BRONZE,
)


# ---------------------------------------------------------------------------------------------
# Databricks: ejecuta un job serverless y lee el estado que deja su notebook
# ---------------------------------------------------------------------------------------------

ESTADO = "activity('Leer_Estado')?.output?.firstRow"

PL_TAREA_DATABRICKS = tarea_con_reintentos(
    "pl_tarea_databricks",
    "Ejecuta un job de Databricks con hasta 3 reintentos y espera exponencial, y lee el estado "
    "que deja el notebook en operaciones/estado_tareas/ para reportar el error real.",
    {
        "job_id": {"type": "string"},
        "inicio_utc": {"type": "string", "defaultValue": "-"},
        "simular_fallo": {"type": "string", "defaultValue": "-"},
    },
    [
        {
            "name": "Ejecutar_Job",
            "type": "DatabricksJob",
            "dependsOn": [],
            # El límite de cada tarea está en su job (infra/orquestacion.tf): de 15 a 60 min.
            # Este es un tope de seguridad por si Databricks no respondiera. Sin reintentos
            # propios: los hace el Until con espera creciente.
            "policy": politica("0.01:15:00", 0, 30),
            # Columnas visibles en el monitor de Data Factory
            "userProperties": [
                {"name": "capa", "value": expr(f"@{P}.capa")},
                {"name": "tarea", "value": expr(f"@{P}.tarea")},
                {"name": "id_lote", "value": expr(f"@{P}.id_lote")},
            ],
            "typeProperties": {
                "jobId": expr(f"@{P}.job_id"),
                "jobParameters": {
                    "id_lote": expr(f"@{P}.id_lote"),
                    "inicio_utc": expr(f"@{P}.inicio_utc"),
                    "simular_fallo": expr(f"@{P}.simular_fallo"),
                },
            },
            "linkedServiceName": {
                "referenceName": "ls_databricks",
                "type": "LinkedServiceReference",
            },
        },
        {
            "name": "Leer_Estado",
            "type": "Lookup",
            "dependsOn": [depende("Ejecutar_Job", "Completed")],
            "policy": politica("0.00:05:00", 1, 15),
            "userProperties": [{"name": "tarea", "value": expr(f"@{P}.tarea")}],
            "typeProperties": {
                "source": bronze.FUENTE_JSON,
                "dataset": dataset(
                    "ds_operaciones_json",
                    carpeta=expr(f"@concat('estado_tareas/', {P}.id_lote)"),
                    archivo=expr(f"@concat({P}.tarea, '.json')"),
                ),
                "firstRowOnly": True,
            },
        },
    ],
    f"equals(coalesce({ESTADO}?.reintentable, 'SI'), 'NO')",
    # Si el notebook no llegó a escribir su estado (por ejemplo, el job no arrancó), queda el
    # mensaje de Data Factory
    f"coalesce({ESTADO}?.mensaje, activity('Ejecutar_Job')?.error?.message, 'sin detalle')",
)


# ---------------------------------------------------------------------------------------------
# Pipeline maestro (DAG)
# ---------------------------------------------------------------------------------------------


def paso(nombre: str, hijo: str, despues_de: str | None, parametros: dict) -> dict:
    return {
        "name": nombre,
        "type": "ExecutePipeline",
        "dependsOn": [depende(despues_de, "Succeeded")] if despues_de else [],
        "policy": {"secureInput": False},
        "userProperties": [],
        "typeProperties": {
            "pipeline": {"referenceName": hijo, "type": "PipelineReference"},
            "waitOnCompletion": True,
            "parameters": {
                "id_lote": expr("@pipeline().RunId"),
                "esperas_s": expr(f"@{P}.esperas_s"),
                **parametros,
            },
        },
    }


# (actividad, capa, notebook, marcador del job que sustituye Terraform)
TAREAS_DATABRICKS = [
    ("Validar_Volumen", "bronze", "validar_volumen", "${job_validar_volumen}"),
    ("Silver", "silver", "silver_transformar", "${job_silver}"),
    ("Gold", "gold", "gold_transformar", "${job_gold}"),
    ("Pruebas_Calidad", "calidad", "pruebas_calidad", "${job_pruebas_calidad}"),
    ("Resumen_Diario", "operacion", "resumen_ejecucion", "${job_resumen}"),
]


def _pasos() -> list[dict]:
    pasos = [
        paso(
            "Bronze",
            "pl_tarea_bronze",
            None,
            {"capa": "bronze", "tarea": "pl_bronze_ingesta", "tablas": expr(f"@{P}.tablas")},
        )
    ]
    for actividad, capa, tarea, job in TAREAS_DATABRICKS:
        pasos.append(
            paso(
                actividad,
                "pl_tarea_databricks",
                pasos[-1]["name"],
                {
                    "capa": capa,
                    "tarea": tarea,
                    "job_id": job,
                    "inicio_utc": expr(
                        "@formatDateTime(pipeline().TriggerTime, 'yyyy-MM-ddTHH:mm:ss')"
                    ),
                    "simular_fallo": expr(f"@{P}.simular_fallo"),
                },
            )
        )
    return pasos


PL_MAESTRO = {
    "name": MAESTRO,
    "properties": {
        "description": (
            "DAG diario de LogiTrack: Bronze → validación de volúmenes → Silver → Gold → pruebas "
            "de calidad → resumen. Cada tarea inicia solo si la anterior terminó bien. Programado "
            "a las 02:00 America/Bogota. Generado por orchestration/generar_pipelines.py."
        ),
        "folder": {"name": "orquestacion"},
        "annotations": ["fase4", "orquestacion"],
        # Una ejecución a la vez: una manual no se cruza con la programada (la segunda espera)
        "concurrency": 1,
        "parameters": {
            # Lista de tablas de Bronze; para probar la alerta: [{"tabla": "TABLA_INEXISTENTE"}]
            "tablas": {
                "type": "array",
                "defaultValue": [{"tabla": t} for t in bronze.TABLAS],
            },
            # Solo para pruebas: nombre de una tabla de Silver o Gold, o código de una prueba (Q1)
            "simular_fallo": {"type": "string", "defaultValue": "-"},
            "esperas_s": {"type": "array", "defaultValue": ESPERAS_S},
        },
        "activities": _pasos(),
    },
}

PIPELINES = [PL_MAESTRO, PL_TAREA_BRONZE, PL_TAREA_DATABRICKS]


def main() -> None:
    SALIDA.mkdir(exist_ok=True)
    for pipeline in PIPELINES:
        ruta = SALIDA / f"{pipeline['name']}.json"
        texto = json.dumps(pipeline, ensure_ascii=False, indent=4) + "\n"
        ruta.write_text(texto, encoding="utf-8", newline="\n")
        print(f"Escrito {ruta.relative_to(RAIZ)} ({len(texto):,} caracteres)")


if __name__ == "__main__":
    main()

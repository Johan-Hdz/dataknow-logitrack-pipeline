"""Pruebas del DAG de Data Factory y de sus alertas (sin conexión a Azure)."""

import importlib.util
import json
import re
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
DIR = RAIZ / "orchestration"

_spec = importlib.util.spec_from_file_location("generar_pipelines", DIR / "generar_pipelines.py")
gen = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gen)


def _recorrer(nodo):
    """Todos los diccionarios anidados de una definición."""
    if isinstance(nodo, dict):
        yield nodo
        for valor in nodo.values():
            yield from _recorrer(valor)
    elif isinstance(nodo, list):
        for valor in nodo:
            yield from _recorrer(valor)


def _actividad(pipeline, nombre):
    return next(a for a in _recorrer(pipeline) if a.get("name") == nombre and "type" in a)


@pytest.mark.parametrize("pipeline", gen.PIPELINES, ids=lambda p: p["name"])
def test_json_versionado_coincide_con_el_generador(pipeline):
    versionado = json.loads(
        (DIR / "pipelines" / f"{pipeline['name']}.json").read_text(encoding="utf-8")
    )
    assert versionado == pipeline, "Ejecuta python orchestration/generar_pipelines.py"


def test_dag_en_cadena_y_solo_con_exito():
    """Silver no inicia sin Bronze y Gold no inicia sin Silver (requisito de la Fase 4)."""
    actividades = gen.PL_MAESTRO["properties"]["activities"]
    assert [a["name"] for a in actividades] == [
        "Bronze",
        "Validar_Volumen",
        "Silver",
        "Gold",
        "Pruebas_Calidad",
        "Resumen_Diario",
    ]
    assert actividades[0]["dependsOn"] == []
    for anterior, actual in zip(actividades, actividades[1:], strict=False):
        assert actual["dependsOn"] == [
            {"activity": anterior["name"], "dependencyConditions": ["Succeeded"]}
        ]


def test_cada_parametro_enviado_existe_en_el_pipeline_hijo():
    hijos = {p["name"]: p["properties"]["parameters"] for p in gen.PIPELINES}
    hijos["pl_bronze_ingesta"] = gen.bronze.PIPELINE["properties"]["parameters"]
    for pipeline in gen.PIPELINES:
        for nodo in _recorrer(pipeline):
            if nodo.get("type") == "ExecutePipeline":
                datos = nodo["typeProperties"]
                esperados = hijos[datos["pipeline"]["referenceName"]]
                assert set(datos["parameters"]) <= set(esperados)
                obligatorios = {k for k, v in esperados.items() if "defaultValue" not in v}
                assert obligatorios <= set(datos["parameters"])


def test_expresiones_con_parentesis_y_comillas_balanceados():
    for pipeline in [*gen.PIPELINES, gen.bronze.PIPELINE]:
        for nodo in _recorrer(pipeline):
            if nodo.get("type") == "Expression" and "SELECT" not in nodo["value"]:
                valor = nodo["value"]
                assert valor.count("'") % 2 == 0, valor
                sin_textos = re.sub(r"'[^']*'", "", valor)
                assert sin_textos.count("(") == sin_textos.count(")"), valor
                assert sin_textos.count("[") == sin_textos.count("]"), valor


def _evaluar(expresion: str, resultado: str, intentos: list, esperas: list):
    """Evalúa en Python el subconjunto de funciones de Data Factory que usa el ciclo."""
    codigo = expresion.lstrip("@")
    for funcion in ("or", "not", "if"):
        codigo = re.sub(rf"\b{funcion}\(", f"{funcion}_(", codigo)
    codigo = codigo.replace("pipeline().parameters.esperas_s", "esperas")
    return eval(  # expresión propia, generada en este repositorio
        codigo,
        {
            "or_": lambda a, b: a or b,
            "not_": lambda a: not a,
            "if_": lambda c, a, b: a if c else b,
            "equals": lambda a, b: a == b,
            "greater": lambda a, b: a > b,
            "sub": lambda a, b: a - b,
            "length": len,
            "min": min,
            "esperas": esperas,
            "variables": {"resultado": resultado, "intentos": intentos}.get,
        },
    )


@pytest.mark.parametrize("pipeline", [gen.PL_TAREA_BRONZE, gen.PL_TAREA_DATABRICKS])
@pytest.mark.parametrize(
    ("resultados", "esperado"),
    [
        # Falla siempre: 4 intentos (1 + 3 reintentos) con espera que se duplica
        (["ERROR"] * 10, [60, 120, 240, 1]),
        # Se recupera en el segundo intento
        (["ERROR", "OK"], [60, 1]),
        # Error definitivo: no se reintenta
        (["ERROR_DEFINITIVO"], [1]),
        (["OK"], [1]),
    ],
)
def test_reintentos_con_espera_exponencial(pipeline, resultados, esperado):
    espera = _actividad(pipeline, "Espera_Exponencial")["typeProperties"]["waitTimeInSeconds"]
    hasta = _actividad(pipeline, "Reintentar_Con_Espera")["typeProperties"]["expression"]
    esperas = pipeline["properties"]["parameters"]["esperas_s"]["defaultValue"]
    intentos, observadas = [], []
    for resultado in resultados:
        intentos.append(resultado)
        observadas.append(_evaluar(espera["value"], resultado, intentos, esperas))
        if _evaluar(hasta["value"], resultado, intentos, esperas):
            break
    assert observadas == esperado


def test_todas_las_tareas_tienen_tiempo_maximo():
    for pipeline in [*gen.PIPELINES, gen.bronze.PIPELINE]:
        for nodo in _recorrer(pipeline):
            if nodo.get("type") in {"Copy", "Lookup", "GetMetadata", "DatabricksJob"}:
                assert "timeout" in nodo["policy"], nodo["name"]


def test_mensaje_de_fallo_coincide_con_la_alerta():
    """La alerta extrae DAG, capa, tarea, lote e intentos del mensaje de Fallar_Tarea."""
    mensaje = _actividad(gen.PL_TAREA_DATABRICKS, "Fallar_Tarea")["typeProperties"]["message"]
    consulta = (DIR / "monitoreo" / "alerta_fallo.kql").read_text(encoding="utf-8")
    for etiqueta in ("[dag=", "[capa=", "[tarea=", "[lote=", "[intentos="):
        assert etiqueta in mensaje["value"]
        assert etiqueta in consulta


def test_marcadores_de_jobs_existen_en_terraform():
    texto = (DIR / "pipelines" / "pl_maestro_logitrack.json").read_text(encoding="utf-8")
    marcadores = set(re.findall(r"\$\{job_(\w+)\}", texto))
    terraform = (RAIZ / "infra" / "orquestacion.tf").read_text(encoding="utf-8")
    bloque = terraform.split("jobs_pipeline = ", 1)[1].split("} : {}", 1)[0]
    assert marcadores == set(re.findall(r"^\s+(\w+)\s+= \{ notebook", bloque, re.MULTILINE))


def test_dimensiones_de_las_alertas_existen_en_su_consulta():
    terraform = (RAIZ / "infra" / "monitoreo.tf").read_text(encoding="utf-8")
    reglas = re.findall(r'consulta\s+= "(\w+\.kql)"\s+dimensiones = \[([^\]]+)\]', terraform)
    assert len(reglas) == 3
    for archivo, dimensiones in reglas:
        salida = (DIR / "monitoreo" / archivo).read_text(encoding="utf-8").rsplit("| project ", 1)
        nombres = re.findall(r'"(\w+)"', dimensiones)
        assert len(nombres) <= 6  # límite de Azure Monitor
        for nombre in nombres:
            assert re.search(rf"\b{nombre}\b", salida[1]), f"{archivo}: {nombre}"

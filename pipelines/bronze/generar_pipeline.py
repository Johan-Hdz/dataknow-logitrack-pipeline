"""Genera pl_bronze_ingesta.json, la definición nativa del pipeline Bronze de Data Factory.

El JSON de Data Factory es largo y repite expresiones; este script es la versión legible y
comentada. Terraform (infra/adf.tf) despliega el JSON generado tal cual con azapi.

Uso (desde la raíz del repositorio):
    python pipelines/bronze/generar_pipeline.py
"""

from __future__ import annotations

import json
from pathlib import Path

SALIDA = Path(__file__).with_name("pl_bronze_ingesta.json")

# Orden de procesamiento: la tabla grande primero para que no quede sola al final del lote
TABLAS = [
    "TMS_ENVIOS",
    "CAL_DESTINATARIOS",
    "DIR_NOVEDADES",
    "GPS_RUTAS",
    "OPE_CONDUCTORES",
    "GEO_ZONAS",
    "CLI_REMITENTES",
]

ZONA_BOGOTA = "SA Pacific Standard Time"  # America/Bogota (supuesto S-05), nombre de Windows


# ---------------------------------------------------------------------------------------------
# Ayudas para construir el JSON de Data Factory
# ---------------------------------------------------------------------------------------------


def expr(valor: str) -> dict:
    """Valor dinámico de Data Factory."""
    return {"value": valor, "type": "Expression"}


def dataset(nombre: str, **parametros) -> dict:
    ref = {"referenceName": nombre, "type": "DatasetReference"}
    if parametros:
        ref["parameters"] = parametros
    return ref


def depende(actividad: str, *condiciones: str) -> dict:
    """Dependencia entre actividades; varias condiciones se combinan con O."""
    return {"activity": actividad, "dependencyConditions": list(condiciones)}


def politica(timeout: str, reintentos: int, intervalo_s: int) -> dict:
    return {
        "timeout": timeout,
        "retry": reintentos,
        "retryIntervalInSeconds": intervalo_s,
        "secureOutput": False,
        "secureInput": False,
    }


LECTURA_ADLS = {
    "type": "AzureBlobFSReadSettings",
    "recursive": False,
    "enablePartitionDiscovery": False,
}
FUENTE_JSON = {
    "type": "JsonSource",
    "storeSettings": LECTURA_ADLS,
    "formatSettings": {"type": "JsonReadSettings"},
}
DESTINO_JSON = {
    "type": "JsonSink",
    "storeSettings": {"type": "AzureBlobFSWriteSettings"},
    "formatSettings": {"type": "JsonWriteSettings", "filePattern": "setOfObjects"},
}

# Salidas que usan varias actividades
MARCA_ANTERIOR = "activity('Leer_Marca_Anterior').output.firstRow.marca_agua"
VENTANA = "activity('Consultar_Ventana').output.firstRow"


def escribir_fila_json(nombre: str, carpeta: str, archivo: str, columnas, dependencias) -> dict:
    """Copy de una sola fila a operaciones/<carpeta>/<archivo>.

    Lee la semilla config/fila_base.json y le agrega columnas calculadas (additionalColumns).
    No consulta Azure SQL: marcas de agua, logs y errores se registran aunque la fuente falle.
    """
    return {
        "name": nombre,
        "type": "Copy",
        "dependsOn": dependencias,
        "policy": politica("0.00:10:00", 2, 30),
        "userProperties": [],
        "typeProperties": {
            "source": {
                **FUENTE_JSON,
                "additionalColumns": [
                    {"name": col, "value": expr(val) if val.startswith("@") else val}
                    for col, val in columnas
                ],
            },
            "sink": DESTINO_JSON,
            "enableStaging": False,
        },
        "inputs": [dataset("ds_operaciones_json", carpeta="config", archivo="fila_base.json")],
        "outputs": [dataset("ds_operaciones_json", carpeta=expr(carpeta), archivo=expr(archivo))],
    }


def columnas_lote(con_tabla: bool = True) -> list[tuple[str, str]]:
    columnas = [
        ("id_lote", "@pipeline().RunId"),
        # RunId de pl_maestro_logitrack: agrupa las ejecuciones de Bronze de un mismo lote diario
        # (con reintentos puede haber varias). "-" si Bronze se ejecuta por separado.
        ("id_lote_maestro", "@pipeline().parameters.id_lote_maestro"),
        ("pipeline", "@pipeline().Pipeline"),
    ]
    if con_tabla:
        columnas.append(("tabla", "@item().tabla"))
    return columnas


def registrar_error(nombre: str, actividad: str, por_tabla: bool = True) -> dict:
    """Escribe en la tabla de errores (operaciones/errores_pipeline) el fallo de una actividad."""
    origen = "item().tabla" if por_tabla else "'FUENTE'"
    return escribir_fila_json(
        nombre,
        "@concat('errores_pipeline/', variables('particion'))",
        f"@concat({origen}, '_', pipeline().RunId, '.json')",
        [
            *columnas_lote(con_tabla=False),
            ("tabla", f"@{origen}" if por_tabla else "FUENTE"),
            ("capa", "bronze"),
            ("actividad", actividad),
            ("codigo_error", f"@string(activity('{actividad}').error.errorCode)"),
            ("mensaje", f"@activity('{actividad}').error.message"),
            ("fecha_utc", "@utcNow()"),
        ],
        [depende(actividad, "Failed")],
    )


def fallar(
    nombre: str, actividad: str, despues_de: str, codigo: str, por_tabla: bool = True
) -> dict:
    """Marca la iteración (o el lote) como fallida después de registrar el error.

    Sin esta actividad, el pipeline terminaría en éxito porque el camino de error sí se completó,
    y la alerta de fallo de la Fase 4 nunca se dispararía. Las demás tablas siguen su curso.
    """
    origen = "item().tabla" if por_tabla else "'fuente'"
    return {
        "name": nombre,
        "type": "Fail",
        "dependsOn": [depende(despues_de, "Succeeded")],
        "userProperties": [],
        "typeProperties": {
            "message": expr(
                f"@concat('Bronze ', {origen}, ': ', activity('{actividad}').error.message)"
            ),
            "errorCode": codigo,
        },
    }


# ---------------------------------------------------------------------------------------------
# Consultas a la fuente
# ---------------------------------------------------------------------------------------------

# Filtro de la ventana incremental. El corte es el segundo actual en hora de Bogotá (exclusivo):
# una fila escrita en este mismo segundo entra en el lote siguiente, nunca se pierde.
FILTRO_VENTANA = (
    f"fec_modificacion > CONVERT(datetime2(0), '@{{{MARCA_ANTERIOR}}}', 126) "
    "AND fec_modificacion < "
    f"CONVERT(datetime2(0), SYSDATETIMEOFFSET() AT TIME ZONE '{ZONA_BOGOTA}')"
)

# Una sola consulta devuelve filas nuevas, marca nueva y lista de columnas.
# Las columnas salen de INFORMATION_SCHEMA en el orden y con los nombres de la fuente.
# TIME no existe en Parquet ni en Spark: su valor se conserva como texto hh:mm:ss (estilo 108).
SQL_VENTANA = (
    "SELECT "
    f"(SELECT COUNT_BIG(*) FROM dbo.[@{{item().tabla}}] WHERE {FILTRO_VENTANA}) AS filas, "
    "(SELECT CONVERT(varchar(19), MAX(fec_modificacion), 126) "
    f"FROM dbo.[@{{item().tabla}}] WHERE {FILTRO_VENTANA}) AS marca_nueva, "
    "(SELECT STRING_AGG(CAST(CASE WHEN DATA_TYPE = 'time' "
    "THEN 'CONVERT(varchar(8), ' + QUOTENAME(COLUMN_NAME) + ', 108) AS ' + QUOTENAME(COLUMN_NAME) "
    "ELSE QUOTENAME(COLUMN_NAME) END AS nvarchar(max)), ', ') "
    "WITHIN GROUP (ORDER BY ORDINAL_POSITION) "
    "FROM INFORMATION_SCHEMA.COLUMNS "
    "WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = '@{item().tabla}') AS columnas"
)

# Copia de la ventana: columnas de la fuente + 3 columnas de auditoría.
# El límite superior es la marca nueva ya calculada: se copia exactamente lo que se contó.
SQL_COPIA = (
    f"SELECT @{{{VENTANA}.columnas}}, "
    "SYSUTCDATETIME() AS _fecha_ingesta_utc, "
    "'@{pipeline().parameters.sistema_fuente}' AS _sistema_fuente, "
    "'@{pipeline().RunId}' AS _id_lote "
    "FROM dbo.[@{item().tabla}] "
    f"WHERE fec_modificacion > CONVERT(datetime2(0), '@{{{MARCA_ANTERIOR}}}', 126) "
    f"AND fec_modificacion <= CONVERT(datetime2(0), '@{{{VENTANA}.marca_nueva}}', 126)"
)

# bronze/<TABLA>/anio=AAAA/mes=MM/dia=DD/<TABLA>_desde_<marca anterior>.parquet
# El nombre depende del inicio de la ventana: reintentar la misma ventana sobrescribe el archivo.
CARPETA_BRONZE = "concat(item().tabla, '/', variables('particion'))"
ARCHIVO_BRONZE = (
    f"concat(item().tabla, '_desde_', replace(replace({MARCA_ANTERIOR}, '-', ''), ':', ''), "
    "'.parquet')"
)
CARPETA_LOG = "@concat('logs_ingesta/', variables('particion'))"
ARCHIVO_LOG = "@concat(item().tabla, '_', pipeline().RunId, '.json')"


# ---------------------------------------------------------------------------------------------
# Actividades por tabla (dentro del ForEach)
# ---------------------------------------------------------------------------------------------

verificar_marca = {
    "name": "Verificar_Marca",
    "type": "GetMetadata",
    "dependsOn": [],
    "policy": politica("0.00:05:00", 2, 30),
    "userProperties": [],
    "typeProperties": {
        "dataset": dataset(
            "ds_operaciones_json",
            carpeta="marcas_agua",
            archivo=expr("@concat(item().tabla, '.json')"),
        ),
        "fieldList": ["exists"],
        "storeSettings": LECTURA_ADLS,
        "formatSettings": {"type": "JsonReadSettings"},
    },
}

# Primera ejecución de una tabla: no hay marca y se lee la semilla config/marca_inicial.json
leer_marca_anterior = {
    "name": "Leer_Marca_Anterior",
    "type": "Lookup",
    "dependsOn": [depende("Verificar_Marca", "Succeeded")],
    "policy": politica("0.00:05:00", 2, 30),
    "userProperties": [],
    "typeProperties": {
        "source": FUENTE_JSON,
        "dataset": dataset(
            "ds_operaciones_json",
            carpeta=expr("@if(activity('Verificar_Marca').output.exists, 'marcas_agua', 'config')"),
            archivo=expr(
                "@if(activity('Verificar_Marca').output.exists, "
                "concat(item().tabla, '.json'), 'marca_inicial.json')"
            ),
        ),
        "firstRowOnly": True,
    },
}

consultar_ventana = {
    "name": "Consultar_Ventana",
    "type": "Lookup",
    "dependsOn": [depende("Leer_Marca_Anterior", "Succeeded")],
    # Sin reintentos propios: Data Factory no distingue errores transitorios de definitivos y aquí
    # repetía 3 veces un error como "tabla inexistente". La base en pausa la resuelve
    # Reactivar_Fuente y los errores transitorios, pl_tarea_bronze con espera exponencial.
    "policy": politica("0.00:10:00", 0, 30),
    "userProperties": [],
    "typeProperties": {
        "source": {
            "type": "AzureSqlSource",
            "sqlReaderQuery": expr(SQL_VENTANA),
            "queryTimeout": "00:10:00",
            "partitionOption": "None",
        },
        "dataset": dataset("ds_sql_consulta"),
        "firstRowOnly": True,
    },
}

copiar_a_bronze = {
    "name": "Copiar_a_Bronze",
    "type": "Copy",
    "dependsOn": [],
    # TMS_ENVIOS completa (2 M de filas) tarda 59 s: 30 min deja margen de sobra. Los reintentos
    # los hace pl_tarea_bronze con espera exponencial; la ventana que falló se repite completa.
    "policy": politica("0.00:30:00", 0, 30),
    "userProperties": [],
    "typeProperties": {
        "source": {
            "type": "AzureSqlSource",
            "sqlReaderQuery": expr(SQL_COPIA),
            "queryTimeout": "00:30:00",
            "partitionOption": "None",
        },
        "sink": {
            "type": "ParquetSink",
            "storeSettings": {"type": "AzureBlobFSWriteSettings"},
            "formatSettings": {"type": "ParquetWriteSettings"},
        },
        "enableStaging": False,
    },
    "inputs": [dataset("ds_sql_consulta")],
    "outputs": [
        dataset(
            "ds_bronze_parquet",
            carpeta=expr(f"@{CARPETA_BRONZE}"),
            archivo=expr(f"@{ARCHIVO_BRONZE}"),
        )
    ],
}

# La marca avanza solo si la copia terminó bien: un fallo repite la misma ventana la próxima vez
registrar_marca = escribir_fila_json(
    "Registrar_Marca",
    "marcas_agua",
    "@concat(item().tabla, '.json')",
    [
        ("tabla", "@item().tabla"),
        ("marca_agua", f"@{VENTANA}.marca_nueva"),
        ("id_lote", "@pipeline().RunId"),
        ("actualizada_utc", "@utcNow()"),
    ],
    [depende("Copiar_a_Bronze", "Succeeded")],
)

registrar_log = escribir_fila_json(
    "Registrar_Log_Ingesta",
    CARPETA_LOG,
    ARCHIVO_LOG,
    [
        *columnas_lote(),
        ("estado", "OK"),
        ("filas", "@string(activity('Copiar_a_Bronze').output.rowsCopied)"),
        ("bytes", "@string(activity('Copiar_a_Bronze').output.dataWritten)"),
        ("duracion_s", "@string(activity('Copiar_a_Bronze').output.copyDuration)"),
        ("marca_desde", f"@{MARCA_ANTERIOR}"),
        ("marca_hasta", f"@{VENTANA}.marca_nueva"),
        ("archivo", f"@concat('bronze/', {CARPETA_BRONZE}, '/', {ARCHIVO_BRONZE})"),
        ("registrado_utc", "@utcNow()"),
    ],
    [depende("Registrar_Marca", "Succeeded")],
)

registrar_sin_cambios = escribir_fila_json(
    "Registrar_Sin_Cambios",
    CARPETA_LOG,
    ARCHIVO_LOG,
    [
        *columnas_lote(),
        ("estado", "SIN_CAMBIOS"),
        ("filas", "0"),
        ("bytes", "0"),
        ("duracion_s", "0"),
        ("marca_desde", f"@{MARCA_ANTERIOR}"),
        ("marca_hasta", f"@{MARCA_ANTERIOR}"),
        ("archivo", "-"),
        ("registrado_utc", "@utcNow()"),
    ],
    [],
)

si_hay_cambios = {
    "name": "Si_Hay_Cambios",
    "type": "IfCondition",
    "dependsOn": [depende("Consultar_Ventana", "Succeeded")],
    "userProperties": [],
    "typeProperties": {
        # Sin filas nuevas no se escribe ningún Parquet: ejecutar dos veces no duplica
        "expression": expr(f"@greater({VENTANA}.filas, 0)"),
        "ifTrueActivities": [
            copiar_a_bronze,
            registrar_marca,
            registrar_log,
            registrar_error("Registrar_Error_Copia", "Copiar_a_Bronze"),
            fallar("Fallar_Copia", "Copiar_a_Bronze", "Registrar_Error_Copia", "BRONZE_COPIA"),
        ],
        "ifFalseActivities": [registrar_sin_cambios],
    },
}

por_cada_tabla = {
    "name": "Por_Cada_Tabla",
    "type": "ForEach",
    "dependsOn": [depende("Reactivar_Fuente", "Succeeded")],
    "userProperties": [],
    "typeProperties": {
        "items": expr("@pipeline().parameters.tablas"),
        "isSequential": False,
        # 4 tablas a la vez: suficiente para la base serverless de 2 vCores
        "batchCount": 4,
        "activities": [
            verificar_marca,
            leer_marca_anterior,
            consultar_ventana,
            si_hay_cambios,
            registrar_error("Registrar_Error_Fuente", "Consultar_Ventana"),
            fallar("Fallar_Fuente", "Consultar_Ventana", "Registrar_Error_Fuente", "BRONZE_FUENTE"),
        ],
    },
}


# ---------------------------------------------------------------------------------------------
# Actividades del lote
# ---------------------------------------------------------------------------------------------


def _fecha(formato: str) -> str:
    return f"convertFromUtc(pipeline().TriggerTime, '{ZONA_BOGOTA}', '{formato}')"


# Fecha de ingesta en hora de Bogotá, la misma para todas las tablas del lote
fijar_particion = {
    "name": "Fijar_Particion",
    "type": "SetVariable",
    "dependsOn": [],
    "userProperties": [],
    "policy": {"secureOutput": False, "secureInput": False},
    "typeProperties": {
        "variableName": "particion",
        "value": expr(
            f"@concat('anio=', {_fecha('yyyy')}, '/mes=', {_fecha('MM')}, '/dia=', {_fecha('dd')})"
        ),
    },
}

# Una base serverless en pausa rechaza la primera conexión mientras se reanuda (≈ 1 min). Esta
# consulta mínima la despierta una sola vez por lote: es el único error que se sabe transitorio,
# y por eso el único de la fuente con reintentos propios.
reactivar_fuente = {
    "name": "Reactivar_Fuente",
    "type": "Lookup",
    "dependsOn": [depende("Fijar_Particion", "Succeeded")],
    "policy": politica("0.00:05:00", 3, 60),
    "userProperties": [],
    "typeProperties": {
        "source": {
            "type": "AzureSqlSource",
            "sqlReaderQuery": "SELECT 1 AS activa",
            "queryTimeout": "00:02:00",
            "partitionOption": "None",
        },
        "dataset": dataset("ds_sql_consulta"),
        "firstRowOnly": True,
    },
}

registrar_resumen = escribir_fila_json(
    "Registrar_Resumen_Lote",
    CARPETA_LOG,
    "@concat('_resumen_', pipeline().RunId, '.json')",
    [
        *columnas_lote(con_tabla=False),
        ("estado", "OK"),
        ("tablas", "@string(length(pipeline().parameters.tablas))"),
        ("inicio_utc", "@string(pipeline().TriggerTime)"),
        ("fin_utc", "@utcNow()"),
        (
            "duracion_total_s",
            "@string(div(sub(ticks(utcNow()), ticks(pipeline().TriggerTime)), 10000000))",
        ),
    ],
    [depende("Por_Cada_Tabla", "Succeeded")],
)

PIPELINE = {
    "name": "pl_bronze_ingesta",
    "properties": {
        "description": (
            "Bronze: copia incremental de las 7 tablas de logitrack_source (Azure SQL) a Parquet "
            "en el contenedor bronze, con 3 columnas de auditoría, partición anio/mes/dia por "
            "fecha de ingesta, marca de agua por tabla y log por ejecución en operaciones. "
            "Generado por pipelines/bronze/generar_pipeline.py."
        ),
        "folder": {"name": "bronze"},
        "annotations": ["fase3", "bronze"],
        # Una ejecución a la vez: dos lotes simultáneos leerían la misma marca de agua
        "concurrency": 1,
        "parameters": {
            "tablas": {"type": "array", "defaultValue": [{"tabla": t} for t in TABLAS]},
            "sistema_fuente": {"type": "string", "defaultValue": "azure_sql.logitrack_source"},
            "id_lote_maestro": {"type": "string", "defaultValue": "-"},
        },
        "variables": {"particion": {"type": "String"}},
        "activities": [
            fijar_particion,
            reactivar_fuente,
            registrar_error("Registrar_Error_Conexion", "Reactivar_Fuente", por_tabla=False),
            fallar(
                "Fallar_Conexion",
                "Reactivar_Fuente",
                "Registrar_Error_Conexion",
                "BRONZE_CONEXION",
                por_tabla=False,
            ),
            por_cada_tabla,
            registrar_resumen,
        ],
    },
}


def main() -> None:
    texto = json.dumps(PIPELINE, ensure_ascii=False, indent=4) + "\n"
    SALIDA.write_text(texto, encoding="utf-8", newline="\n")
    print(f"Escrito {SALIDA} ({len(texto):,} caracteres)")


if __name__ == "__main__":
    main()

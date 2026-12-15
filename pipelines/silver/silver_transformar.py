# Databricks notebook source
# MAGIC %md
# MAGIC # Silver — limpieza y conformación (pasos 3.8 y 3.9)
# MAGIC
# MAGIC Lee el Parquet de Bronze y produce las 7 tablas de `logitrack_<entorno>.silver` en Delta.
# MAGIC
# MAGIC - **Deduplicación:** duplicados exactos (A1) y versión más reciente por llave; otra versión
# MAGIC   del mismo lote de Bronze es un reproceso del legado (A2) y va a errores.
# MAGIC - **Tipado:** marcas de tiempo de negocio como `TIMESTAMP_NTZ` en hora de Bogotá (S-05);
# MAGIC   fecha + hora → `ts_*` (R1).
# MAGIC - **Nulos:** exclusión (críticas), imputación o indicador; nulos estructurales permitidos.
# MAGIC - **Reglas:** anomalías A3 a A10 e integridad referencial → `operaciones.err_pipeline`.
# MAGIC - **PII:** HMAC-SHA256 con clave del gestor de secretos, versión enmascarada y redacción de
# MAGIC   teléfonos y correos en texto libre (A11).
# MAGIC - **Calidad:** `operaciones.calidad_silver_tablas` y `calidad_silver_columnas` por lote.
# MAGIC
# MAGIC Idempotente: cada tabla Silver se reconstruye desde Bronze y se sobrescribe de forma
# MAGIC atómica; calidad y errores del mismo `id_lote` se reemplazan.

# COMMAND ----------

import hashlib
import hmac
import uuid
from datetime import UTC, datetime
from functools import reduce

import pandas as pd
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf

dbutils.widgets.text("entorno", "dev")
dbutils.widgets.text("id_lote", "")

ENTORNO = dbutils.widgets.get("entorno")
ID_LOTE = dbutils.widgets.get("id_lote") or f"manual-{uuid.uuid4()}"
CATALOGO = f"logitrack_{ENTORNO}"
INICIO = datetime.now(UTC)

# Data Factory escribe DATETIME2 (hora de Bogotá sin zona) como instante UTC en Parquet.
# Con la sesión en UTC, el valor de pared se conserva y se guarda como TIMESTAMP_NTZ.
spark.conf.set("spark.sql.session.timeZone", "UTC")

FECHA_MINIMA = "2016-01-01"  # fundación de la empresa (A4)
HOY_BOGOTA = F.to_date(F.from_utc_timestamp(F.current_timestamp(), "America/Bogota"))


def ruta(contenedor: str) -> str:
    fila = spark.sql(f"DESCRIBE EXTERNAL LOCATION el_{contenedor}_{ENTORNO}").collect()[0]
    return fila["url"].rstrip("/") + "/"


BRONZE, OPERACIONES = ruta("bronze"), ruta("operaciones")
print(f"Lote {ID_LOTE} · Bronze {BRONZE} · catálogo {CATALOGO}")

# COMMAND ----------

# MAGIC %md ## Utilidades: PII, errores y calidad

# COMMAND ----------

_CLAVE = dbutils.secrets.get(f"dataknow-{ENTORNO}", "hmac-pii").encode()


@pandas_udf("string")
def hmac_sha256(valores: pd.Series) -> pd.Series:
    """HMAC-SHA256 en hexadecimal; nulo se conserva nulo."""
    return valores.map(
        lambda v: (
            None if v is None else hmac.new(_CLAVE, str(v).encode(), hashlib.sha256).hexdigest()
        )
    )


PATRON_CORREO = r"[\w.+-]+@[\w-]+(\.[\w-]+)+"
PATRON_TELEFONO = r"(\+?57[\s-]?)?3\d{2}[\s-]?\d{3}[\s-]?\d{4}"
PATRON_DOCUMENTO = r"\b\d{7,10}\b"


def redactar(columna: str):
    """Texto libre sin correos, teléfonos ni números de documento (A11)."""
    texto = F.regexp_replace(F.col(columna), PATRON_CORREO, "[CORREO]")
    texto = F.regexp_replace(texto, PATRON_TELEFONO, "[TELEFONO]")
    return F.regexp_replace(texto, PATRON_DOCUMENTO, "[DOCUMENTO]")


def enmascarar(columna: str):
    return F.when(F.col(columna).isNull(), None).otherwise(
        F.concat(F.substring(F.col(columna), 1, 1), F.lit("***"))
    )


errores: list[DataFrame] = []
calidad_tablas: list[dict] = []
calidad_columnas: list[tuple] = []


def a_errores(df: DataFrame, tabla: str, llave: list[str], regla: str, motivo: str) -> None:
    """Registra filas rechazadas (ya sin PII) en la tabla de errores con su motivo."""
    columnas = [c for c in df.columns if not c.startswith("_")]
    errores.append(
        df.select(
            F.lit(ID_LOTE).alias("id_lote"),
            F.lit("silver").alias("capa"),
            F.lit(tabla).alias("tabla"),
            F.concat_ws("|", *[F.col(c).cast("string") for c in llave]).alias("clave_registro"),
            F.lit(regla).alias("regla"),
            F.lit(motivo).alias("motivo"),
            F.to_json(F.struct(*columnas)).alias("registro_original"),
            F.current_timestamp().alias("fecha_utc"),
        )
    )


def aplicar_reglas(df: DataFrame, tabla: str, llave: list[str], reglas: list) -> tuple:
    """Cada regla (código, motivo, condición de rechazo) separa sus filas; una fila cae en la
    primera regla que incumple. Devuelve (filas válidas, rechazadas)."""
    rechazadas = 0
    for regla, motivo, condicion in reglas:
        df = df.withColumn("_rechazo", F.coalesce(condicion, F.lit(False))).cache()
        malas = df.where("_rechazo").drop("_rechazo")
        n = malas.count()
        if n:
            a_errores(malas, tabla, llave, regla, motivo)
        rechazadas += n
        df = df.where(~F.col("_rechazo")).drop("_rechazo")
    return df, rechazadas


def leer_bronze(tabla: str) -> DataFrame:
    df = spark.read.parquet(BRONZE + tabla).drop("anio", "mes", "dia")
    # Marcas de tiempo de negocio: valor de pared de Bogotá, sin zona
    for nombre, tipo in df.dtypes:
        if tipo == "timestamp" and not nombre.startswith("_"):
            df = df.withColumn(nombre, F.col(nombre).cast("timestamp_ntz"))
    return df


def deduplicar(df: DataFrame, tabla: str, llave: list[str]) -> tuple:
    """A1: duplicados exactos. Versiones: la más reciente por llave; una versión distinta del
    mismo lote de Bronze es un reproceso del legado (A2) y va a errores; una versión de un lote
    anterior es una actualización normal (carga incremental) y solo se reemplaza."""
    fuente = [c for c in df.columns if not c.startswith("_")]
    filas_bronze = df.count()

    w_exacto = Window.partitionBy(F.xxhash64(*fuente), *llave).orderBy("_fecha_ingesta_utc")
    df = df.withColumn("_n", F.row_number().over(w_exacto))
    duplicados = df.where("_n > 1").count()
    df = df.where("_n = 1").drop("_n")

    w_version = Window.partitionBy(*llave).orderBy(
        F.col("fec_modificacion").desc(), F.col("_fecha_ingesta_utc").desc()
    )
    df = (
        df.withColumn("_rn", F.row_number().over(w_version))
        .withColumn("_lote_vigente", F.first("_id_lote").over(w_version))
        .cache()
    )
    anteriores = df.where("_rn > 1")
    reproceso = anteriores.where(F.col("_id_lote") == F.col("_lote_vigente"))
    n_reproceso = reproceso.count()
    if n_reproceso:
        a_errores(
            reproceso, tabla, llave, "A2", "Mismo identificador con otro contenido en el mismo lote"
        )
    reemplazadas = anteriores.count() - n_reproceso
    df = df.where("_rn = 1").drop("_rn", "_lote_vigente")
    return df, {
        "filas_bronze": filas_bronze,
        "duplicados_exactos": duplicados,
        "versiones_reemplazadas": reemplazadas,
        "rechazados_a2": n_reproceso,
    }


def perfil_nulos(df: DataFrame, tabla: str, estrategia: dict) -> None:
    """% de nulos por columna de la fuente, antes de imputar, con su estrategia documentada."""
    fuente = [c for c in df.columns if not c.startswith("_")]
    total = df.count()
    conteos = df.select([F.sum(F.col(c).isNull().cast("long")).alias(c) for c in fuente]).first()
    for c in fuente:
        nulos = conteos[c] or 0
        tipo, accion = estrategia.get(c, ("critica", "Exclusión del registro (error NULO_CRITICO)"))
        calidad_columnas.append(
            (tabla, c, int(nulos), round(100.0 * nulos / total, 4) if total else 0.0, tipo, accion)
        )


def excluir_nulos_criticos(
    df: DataFrame,
    tabla: str,
    llave: list[str],
    estrategia: dict,
    fuente: list[str],
    renombres: dict | None = None,
) -> tuple:
    """Exclusión de registros con un campo crítico nulo: toda columna de la fuente sin otra
    estrategia. Para columnas con PII se revisa su versión seudonimizada (renombres), así la
    tabla de errores nunca guarda el dato original."""
    renombres = renombres or {}
    criticas = [renombres.get(c, c) for c in fuente if c not in estrategia]
    condicion = reduce(lambda a, b: a | b, [F.col(c).isNull() for c in criticas])
    return aplicar_reglas(df, tabla, llave, [("NULO_CRITICO", "Campo obligatorio nulo", condicion)])


def ts(fecha: str, hora: str):
    """Fecha + hora (texto hh:mm:ss de Bronze) → TIMESTAMP_NTZ; nulo si falta alguna (R1)."""
    return F.when(
        F.col(fecha).isNotNull() & F.col(hora).isNotNull(),
        F.to_timestamp_ntz(F.concat(F.col(fecha).cast("string"), F.lit(" "), F.col(hora))),
    )


def huerfanos_a_errores(
    df: DataFrame, tabla: str, llave: list[str], columna: str, validos: DataFrame, clave: str
) -> tuple:
    """Integridad referencial (A5): los registros sin padre en la dimensión van a errores."""
    ref = validos.select(F.col(clave).alias("_ref"))
    df = df.join(ref, df[columna] == ref["_ref"], "left").cache()
    huerfanos = df.where(F.col("_ref").isNull()).drop("_ref")
    n = huerfanos.count()
    if n:
        a_errores(huerfanos, tabla, llave, "A5", f"{columna} sin registro válido en la dimensión")
    return df.where(F.col("_ref").isNotNull()).drop("_ref"), n


def fuente_de(df: DataFrame) -> list[str]:
    return [c for c in df.columns if not c.startswith("_")]


LLAVES = {
    "GEO_ZONAS": ["id_zona"],
    "CLI_REMITENTES": ["id_remitente"],
    "OPE_CONDUCTORES": ["cond_id"],
    "TMS_ENVIOS": ["id_envio"],
    "GPS_RUTAS": ["id_ruta"],
    "CAL_DESTINATARIOS": ["id_calificacion"],
    "DIR_NOVEDADES": ["id_novedad"],
}


def guardar(df: DataFrame, tabla: str, metricas: dict, rechazados: int, comentario: str) -> None:
    # Un join que multiplica filas (por ejemplo, un catálogo con llaves repetidas) se detecta aquí
    repetidas = df.groupBy(*LLAVES[tabla]).count().where("count > 1").count()
    assert repetidas == 0, f"{tabla}: {repetidas} llaves repetidas antes de escribir Silver"
    destino = f"{CATALOGO}.silver.{tabla.lower()}"
    salida = (
        df.withColumnRenamed("_fecha_ingesta_utc", "bronze_fecha_ingesta_utc")
        .withColumnRenamed("_id_lote", "bronze_id_lote")
        .drop("_sistema_fuente")
        .withColumn("silver_id_lote", F.lit(ID_LOTE))
        .withColumn("silver_procesado_utc", F.current_timestamp())
    )
    (
        salida.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(destino)
    )
    spark.sql(f"COMMENT ON TABLE {destino} IS '{comentario}'")
    filas = spark.table(destino).count()
    evaluados = filas + rechazados
    calidad_tablas.append(
        {
            **metricas,
            "tabla": tabla,
            "rechazados": rechazados,
            "filas_silver": filas,
            "pct_conformes": round(100.0 * filas / evaluados, 4) if evaluados else 100.0,
        }
    )
    print(f"{tabla}: {filas:,} filas en Silver · {rechazados:,} rechazadas · {metricas}")


def seed(nombre: str) -> DataFrame:
    return spark.read.option("header", True).csv(f"{OPERACIONES}seeds/{nombre}.csv")


# COMMAND ----------

# MAGIC %md ## Dimensiones

# COMMAND ----------

# GEO_ZONAS: enriquecida con ciudad y departamento (seed de ciudades)
tabla, llave = "GEO_ZONAS", ["id_zona"]
estrategia = {"barrio_referencia": ("no_critica", "Imputación: 'Sin referencia'")}
df, metricas = deduplicar(leer_bronze(tabla), tabla, llave)
perfil_nulos(df, tabla, estrategia)
df, r_nulos = excluir_nulos_criticos(df, tabla, llave, estrategia, fuente_de(df))
ciudades = seed("ciudades").select(
    F.col("id_ciudad").cast("smallint"), "nombre_ciudad", "departamento"
)
df = df.join(ciudades, "id_ciudad", "left")
df, r_reglas = aplicar_reglas(
    df,
    tabla,
    llave,
    [
        ("CATALOGO", "id_ciudad fuera del catálogo de ciudades", F.col("nombre_ciudad").isNull()),
        ("RANGO", "nivel_trafico_prom fuera de 1 a 5", ~F.col("nivel_trafico_prom").between(1, 5)),
    ],
)
df = df.withColumn("barrio_referencia", F.coalesce("barrio_referencia", F.lit("Sin referencia")))
rechazados = r_nulos + r_reglas + metricas["rechazados_a2"]
guardar(df, tabla, metricas, rechazados, "Zonas de entrega con ciudad y departamento")
zonas_validas = spark.table(f"{CATALOGO}.silver.geo_zonas").select("id_zona")

# COMMAND ----------

# CLI_REMITENTES: SLA numérico en horas (A7) y segmento de industria estandarizado
tabla, llave = "CLI_REMITENTES", ["id_remitente"]
estrategia = {}
df, metricas = deduplicar(leer_bronze(tabla), tabla, llave)
perfil_nulos(df, tabla, estrategia)
df, r_nulos = excluir_nulos_criticos(df, tabla, llave, estrategia, fuente_de(df))
# Las variantes difieren solo en mayúsculas ("Moto", "MOTO"): al normalizar la llave se repiten y
# el join multiplicaría filas. Se deja una fila por variante normalizada.
segmentos = (
    seed("segmentos_cliente")
    .select(F.lower(F.trim("variante_fuente")).alias("_variante"), "segmento")
    .dropDuplicates(["_variante"])
)
sla = F.regexp_extract("sla_entrega_horas", r"^\s*(\d+)\s*(h|hrs|horas)?\s*$", 1)
df = (
    df.withColumn("ind_sla_texto", (~F.col("sla_entrega_horas").rlike(r"^\s*\d+\s*$")).cast("int"))
    .withColumn("sla_entrega_horas", F.when(sla == "", None).otherwise(sla).cast("int"))
    .withColumn("_variante", F.lower(F.trim("tipo_cliente")))
    .join(segmentos, "_variante", "left")
    .drop("_variante")
    .withColumn("segmento", F.coalesce("segmento", F.lit("Otro")))
    .withColumn("activo", F.col("activo").cast("boolean"))
)
df, r_reglas = aplicar_reglas(
    df,
    tabla,
    llave,
    [("A7", "sla_entrega_horas no convertible a horas", F.col("sla_entrega_horas").isNull())],
)
rechazados = r_nulos + r_reglas + metricas["rechazados_a2"]
guardar(df, tabla, metricas, rechazados, "Remitentes con SLA en horas y segmento estandarizado")
remitentes_validos = spark.table(f"{CATALOGO}.silver.cli_remitentes").select("id_remitente")

# COMMAND ----------

# OPE_CONDUCTORES: PII seudonimizada antes de cualquier validación; vehículo en catálogo controlado
tabla, llave = "OPE_CONDUCTORES", ["cond_id"]
estrategia = {
    "calific_promedio_acum": ("no_critica", "Indicador binario ind_calific_nula; se conserva nulo"),
}
df, metricas = deduplicar(leer_bronze(tabla), tabla, llave)
perfil_nulos(df, tabla, estrategia)
fuente = fuente_de(df)
df = (
    df.withColumn("nomb_cond_hmac", hmac_sha256("nomb_cond"))
    .withColumn("apell_cond_hmac", hmac_sha256("apell_cond"))
    .withColumn(
        "nombre_enmascarado", F.concat_ws(" ", enmascarar("nomb_cond"), enmascarar("apell_cond"))
    )
    .withColumn("num_doc_hmac", hmac_sha256("num_doc_hash"))
    .drop("nomb_cond", "apell_cond", "num_doc_hash")
)
pii = {
    "nomb_cond": "nomb_cond_hmac",
    "apell_cond": "apell_cond_hmac",
    "num_doc_hash": "num_doc_hmac",
}
df, r_nulos = excluir_nulos_criticos(df, tabla, llave, estrategia, fuente, pii)
vehiculos = (
    seed("tipos_vehiculo")
    .select(
        F.lower(F.trim("variante_fuente")).alias("_variante"), F.col("categoria").alias("vehiculo")
    )
    .dropDuplicates(["_variante"])
)
df = (
    df.withColumn("_variante", F.lower(F.trim("tip_vehiculo")))
    .join(vehiculos, "_variante", "left")
    .drop("_variante")
    .withColumn("ind_calific_nula", F.col("calific_promedio_acum").isNull().cast("int"))
    .withColumn("activo", F.col("activo").cast("boolean"))
)
df, r_reglas = aplicar_reglas(
    df,
    tabla,
    llave,
    [("CATALOGO", "tip_vehiculo fuera del catálogo controlado", F.col("vehiculo").isNull())],
)
# La zona asignada es una referencia lógica (no FK): se registra el caso sin excluir al conductor
sin_zona = df.join(zonas_validas, df.cod_zona_asignada == zonas_validas.id_zona, "left_anti")
if sin_zona.count():
    a_errores(sin_zona, tabla, llave, "A5", "cod_zona_asignada sin zona (se conserva)")
rechazados = r_nulos + r_reglas + metricas["rechazados_a2"]
guardar(df, tabla, metricas, rechazados, "Conductores sin PII directa (HMAC y enmascarado)")
conductores_validos = spark.table(f"{CATALOGO}.silver.ope_conductores").select("cond_id")

# COMMAND ----------

# MAGIC %md ## Hechos

# COMMAND ----------

# TMS_ENVIOS: marcas de tiempo (R1), intentos (R5), motivo legible (R6) y anomalías A3 a A10
tabla, llave = "TMS_ENVIOS", ["id_envio"]
estructural = "estructural"
estrategia = {
    "peso_kg": ("no_critica", "Indicador binario ind_peso_nulo; se conserva nulo"),
    "fec_intento1": (estructural, "Permitido: aún sin intento"),
    "hra_intento1": (estructural, "Permitido: aún sin intento"),
    "resultado_intento1": (estructural, "Permitido: aún sin intento"),
    "fec_intento2": (estructural, "Permitido: sin segundo intento"),
    "hra_intento2": (estructural, "Permitido: sin segundo intento"),
    "resultado_intento2": (estructural, "Permitido: sin segundo intento"),
    "fec_entrega_real": (estructural, "Permitido: no entregado (A10 si el estado es Entregado)"),
    "motivo_fallo_cod": (estructural, "Permitido: sin intento fallido"),
}
df, metricas = deduplicar(leer_bronze(tabla), tabla, llave)
perfil_nulos(df, tabla, estrategia)
df, r_nulos = excluir_nulos_criticos(df, tabla, llave, estrategia, fuente_de(df))
motivos = seed("motivos_fallo").select(
    F.col("motivo_fallo_cod").alias("_motivo"), F.col("descripcion").alias("motivo_fallo_desc")
)
df = (
    df.withColumn("ts_recepcion", ts("fec_recepcion", "hra_recepcion"))
    .withColumn("ts_intento1", ts("fec_intento1", "hra_intento1"))
    .withColumn("ts_intento2", ts("fec_intento2", "hra_intento2"))
    .withColumn(
        "motivo_fallo_cod", F.upper(F.regexp_replace(F.trim("motivo_fallo_cod"), r"\s+", "_"))
    )
    .join(motivos, F.col("motivo_fallo_cod") == F.col("_motivo"), "left")
    .drop("_motivo")
    .withColumn(
        "num_intentos",
        F.col("fec_intento1").isNotNull().cast("int")
        + F.col("fec_intento2").isNotNull().cast("int"),
    )
    .withColumn("ind_peso_nulo", F.col("peso_kg").isNull().cast("int"))
)
df, r_reglas = aplicar_reglas(
    df,
    tabla,
    llave,
    [
        (
            "A4",
            "fec_recepcion fuera de rango (antes de 2016 o futura)",
            (F.col("fec_recepcion") < F.lit(FECHA_MINIMA)) | (F.col("fec_recepcion") > HOY_BOGOTA),
        ),
        (
            "A3",
            "fec_entrega_real anterior a la recepción",
            F.col("fec_entrega_real") < F.col("ts_recepcion"),
        ),
        (
            "A10",
            "Estado Entregado sin fec_entrega_real",
            (F.col("estado_final") == "Entregado") & F.col("fec_entrega_real").isNull(),
        ),
        (
            "A10",
            "Segundo intento sin primer intento",
            F.col("fec_intento2").isNotNull() & F.col("fec_intento1").isNull(),
        ),
        (
            "A6",
            "motivo_fallo_cod fuera del catálogo",
            F.col("motivo_fallo_cod").isNotNull() & F.col("motivo_fallo_desc").isNull(),
        ),
    ],
)
r_ref = 0
for columna, validos, clave in [
    ("cond_id", conductores_validos, "cond_id"),
    ("id_zona_destino", zonas_validas, "id_zona"),
    ("id_remitente", remitentes_validos, "id_remitente"),
]:
    df, n = huerfanos_a_errores(df, tabla, llave, columna, validos, clave)
    r_ref += n
rechazados = r_nulos + r_reglas + r_ref + metricas["rechazados_a2"]
guardar(df, tabla, metricas, rechazados, "Envíos limpios, tipados y con integridad referencial")
envios_validos = spark.table(f"{CATALOGO}.silver.tms_envios").select("id_envio")

# Autocomprobación de zona horaria: la marca máxima leída de Bronze debe ser exactamente la
# marca de agua que guardó Data Factory (mismo valor de pared de Bogotá)
marca_adf = spark.read.json(f"{OPERACIONES}marcas_agua/TMS_ENVIOS.json").first()["marca_agua"]
marca_spark = (
    leer_bronze(tabla)
    .agg(F.date_format(F.max("fec_modificacion"), "yyyy-MM-dd'T'HH:mm:ss"))
    .first()[0]
)
assert marca_spark == marca_adf, f"Zona horaria desplazada: Spark {marca_spark}, ADF {marca_adf}"
print(f"Zona horaria correcta: marca máxima {marca_spark} = marca de agua de Data Factory")

# COMMAND ----------

# GPS_RUTAS: marcas de tiempo de la ruta y anomalías A4 y A9
tabla, llave = "GPS_RUTAS", ["id_ruta"]
estrategia = {
    "consumo_combustible": ("no_critica", "Indicador binario ind_consumo_nulo; se conserva nulo"),
}
df, metricas = deduplicar(leer_bronze(tabla), tabla, llave)
perfil_nulos(df, tabla, estrategia)
df, r_nulos = excluir_nulos_criticos(df, tabla, llave, estrategia, fuente_de(df))
df = (
    df.withColumn("ts_inicio", ts("fec_ruta", "hra_inicio"))
    .withColumn("ts_fin", ts("fec_ruta", "hra_fin"))
    .withColumn("ind_consumo_nulo", F.col("consumo_combustible").isNull().cast("int"))
)
df, r_reglas = aplicar_reglas(
    df,
    tabla,
    llave,
    [
        (
            "A4",
            "fec_ruta fuera de rango (antes de 2016 o futura)",
            (F.col("fec_ruta") < F.lit(FECHA_MINIMA)) | (F.col("fec_ruta") > HOY_BOGOTA),
        ),
        ("A9", "hra_fin igual o anterior a hra_inicio", F.col("ts_fin") <= F.col("ts_inicio")),
        ("A9", "km_recorridos igual a cero", F.col("km_recorridos") <= 0),
    ],
)
df, r_ref = huerfanos_a_errores(df, tabla, llave, "cond_id", conductores_validos, "cond_id")
rechazados = r_nulos + r_reglas + r_ref + metricas["rechazados_a2"]
guardar(df, tabla, metricas, rechazados, "Rutas GPS válidas con marcas de tiempo")

# COMMAND ----------

# CAL_DESTINATARIOS: PII redactada antes de validar (A11), puntaje fuera de rango (A8), A5
tabla, llave = "CAL_DESTINATARIOS", ["id_calificacion"]
estrategia = {
    "comentario_texto": ("no_critica", "Imputación: 'Sin comentario'"),
    "canal_calificacion": ("no_critica", "Imputación: 'Desconocido'"),
}
df, metricas = deduplicar(leer_bronze(tabla), tabla, llave)
perfil_nulos(df, tabla, estrategia)
df = (
    df.withColumn("_redactado", redactar("comentario_texto"))
    .withColumn(
        "ind_pii_detectada",
        F.coalesce((F.col("_redactado") != F.col("comentario_texto")).cast("int"), F.lit(0)),
    )
    .withColumn("comentario_texto", F.coalesce("_redactado", F.lit("Sin comentario")))
    .drop("_redactado")
    .withColumn("canal_calificacion", F.coalesce("canal_calificacion", F.lit("Desconocido")))
)
df, r_nulos = excluir_nulos_criticos(df, tabla, llave, estrategia, fuente_de(df))
df = df.withColumn("ind_puntaje_invalido", (~F.col("puntaje_1_5").between(1, 5)).cast("int"))
invalidos = df.where("ind_puntaje_invalido = 1")
if invalidos.count():
    a_errores(invalidos, tabla, llave, "A8", "puntaje_1_5 fuera de 1 a 5 (se conserva como nulo)")
df = df.withColumn(
    "puntaje_1_5", F.when(F.col("ind_puntaje_invalido") == 1, None).otherwise(F.col("puntaje_1_5"))
)
df, r_ref = huerfanos_a_errores(df, tabla, llave, "id_envio", envios_validos, "id_envio")
rechazados = r_nulos + r_ref + metricas["rechazados_a2"]
guardar(df, tabla, metricas, rechazados, "Calificaciones con comentarios sin PII")

# COMMAND ----------

# DIR_NOVEDADES: agente seudonimizado y texto redactado antes de validar; tipo de novedad
tabla, llave = "DIR_NOVEDADES", ["id_novedad"]
estrategia = {"desc_novedad": ("no_critica", "Imputación: 'Sin descripción'")}
df, metricas = deduplicar(leer_bronze(tabla), tabla, llave)
perfil_nulos(df, tabla, estrategia)
fuente = fuente_de(df)
df = (
    df.withColumn("id_agente_hmac", hmac_sha256(F.col("id_agente_registro").cast("string")))
    .drop("id_agente_registro")
    .withColumn("_redactado", redactar("desc_novedad"))
    .withColumn(
        "ind_pii_detectada",
        F.coalesce((F.col("_redactado") != F.col("desc_novedad")).cast("int"), F.lit(0)),
    )
    .withColumn("desc_novedad", F.coalesce("_redactado", F.lit("Sin descripción")))
    .drop("_redactado")
)
df, r_nulos = excluir_nulos_criticos(
    df, tabla, llave, estrategia, fuente, {"id_agente_registro": "id_agente_hmac"}
)
tipos = seed("tipos_novedad").select(
    F.col("tip_novedad").alias("_tipo"),
    F.col("descripcion").alias("tip_novedad_desc"),
    (F.col("es_devolucion") == "1").alias("es_devolucion"),
)
df = (
    df.join(tipos, F.col("tip_novedad") == F.col("_tipo"), "left")
    .drop("_tipo")
    .withColumn("requiere_accion", F.col("requiere_accion").cast("boolean"))
)
df, r_reglas = aplicar_reglas(
    df,
    tabla,
    llave,
    [("CATALOGO", "tip_novedad fuera del catálogo", F.col("tip_novedad_desc").isNull())],
)
df, r_ref = huerfanos_a_errores(df, tabla, llave, "id_envio", envios_validos, "id_envio")
rechazados = r_nulos + r_reglas + r_ref + metricas["rechazados_a2"]
guardar(df, tabla, metricas, rechazados, "Novedades con agente seudonimizado y texto sin PII")

# COMMAND ----------

# MAGIC %md ## Tabla de errores y reporte de calidad

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOGO}.operaciones.err_pipeline (
    id_lote STRING, capa STRING, tabla STRING, clave_registro STRING, regla STRING,
    motivo STRING, registro_original STRING, fecha_utc TIMESTAMP
) COMMENT 'Tabla de errores del pipeline: registros rechazados y fallos de actividades'
""")

# Errores de Silver de este lote (se reemplazan si el lote se vuelve a ejecutar)
spark.sql(
    f"DELETE FROM {CATALOGO}.operaciones.err_pipeline "
    f"WHERE capa = 'silver' AND id_lote = '{ID_LOTE}'"
)
if errores:
    reduce(DataFrame.unionByName, errores).write.mode("append").saveAsTable(
        f"{CATALOGO}.operaciones.err_pipeline"
    )

# Errores que Data Factory registró en Bronze (JSON en operaciones/errores_pipeline/)
try:
    bronze_err = spark.read.json(f"{OPERACIONES}errores_pipeline/").select(
        F.col("id_lote"),
        F.lit("bronze").alias("capa"),
        F.col("tabla"),
        F.lit(None).cast("string").alias("clave_registro"),
        F.concat_ws(":", F.col("actividad"), F.col("codigo_error")).alias("regla"),
        F.col("mensaje").alias("motivo"),
        F.lit(None).cast("string").alias("registro_original"),
        F.to_timestamp(F.substring("fecha_utc", 1, 19)).alias("fecha_utc"),
    )
    bronze_err.createOrReplaceTempView("_bronze_err")
    spark.sql(f"""
        MERGE INTO {CATALOGO}.operaciones.err_pipeline AS t
        USING _bronze_err AS s
        ON t.capa = 'bronze' AND t.id_lote = s.id_lote AND t.tabla = s.tabla AND t.regla = s.regla
        WHEN NOT MATCHED THEN INSERT *
    """)
except Exception as error:  # sin carpeta de errores todavía: nada que cargar
    print(f"Sin errores de Bronze que cargar: {str(error).splitlines()[0][:120]}")

# Reporte de calidad por ejecución
fin = datetime.now(UTC)
tablas_df = spark.createDataFrame(
    [
        (
            ID_LOTE,
            fin,
            c["tabla"],
            c["filas_bronze"],
            c["duplicados_exactos"],
            c["versiones_reemplazadas"],
            c["rechazados"],
            c["filas_silver"],
            c["pct_conformes"],
        )
        for c in calidad_tablas
    ],
    "id_lote string, fecha_utc timestamp, tabla string, filas_bronze long, "
    "duplicados_exactos long, versiones_reemplazadas long, rechazados long, "
    "filas_silver long, pct_conformes double",
)
columnas_df = spark.createDataFrame(
    [(ID_LOTE, fin, *fila) for fila in calidad_columnas],
    "id_lote string, fecha_utc timestamp, tabla string, columna string, nulos long, "
    "pct_nulos double, clasificacion string, estrategia string",
)
for nombre, datos in [
    ("calidad_silver_tablas", tablas_df),
    ("calidad_silver_columnas", columnas_df),
]:
    destino = f"{CATALOGO}.operaciones.{nombre}"
    if spark.catalog.tableExists(destino):
        spark.sql(f"DELETE FROM {destino} WHERE id_lote = '{ID_LOTE}'")
    datos.write.mode("append").saveAsTable(destino)

print(f"Silver terminado en {(fin - INICIO).seconds} s · lote {ID_LOTE}")
display(tablas_df)

# COMMAND ----------

display(
    spark.sql(f"""
    SELECT tabla, regla, motivo, COUNT(*) AS registros
    FROM {CATALOGO}.operaciones.err_pipeline
    WHERE id_lote = '{ID_LOTE}' OR capa = 'bronze'
    GROUP BY tabla, regla, motivo
    ORDER BY tabla, registros DESC
""")
)

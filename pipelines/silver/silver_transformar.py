# Databricks notebook source
# MAGIC %md
# MAGIC # Silver — limpieza y conformación (pasos 3.8, 3.9 y 4.2)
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
# MAGIC **Una tarea por tabla.** Si una falla, el error queda en `err_pipeline`, se omiten solo las
# MAGIC tablas que dependen de ella y el resto se procesa. En un reintento del mismo `id_lote`, las
# MAGIC tablas que ya terminaron no se repiten.
# MAGIC
# MAGIC **Una lectura por tabla.** Cada fila de Bronze se etiqueta con su versión y la primera regla
# MAGIC que incumple, y se guarda en una tabla intermedia (`operaciones.stg_silver_*`); conteos,
# MAGIC errores, nulos y tabla final salen de ahí. Sin `.cache()`, corre en cómputo serverless.
# MAGIC
# MAGIC Idempotente: cada tabla Silver se reconstruye desde Bronze y se sobrescribe de forma
# MAGIC atómica; calidad y errores del mismo `id_lote` se reemplazan.

# COMMAND ----------

# MAGIC %run ../operacion/utilidades

# COMMAND ----------

import hashlib
import hmac
from functools import reduce

import pandas as pd
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf

FECHA_MINIMA = "2016-01-01"  # fundación de la empresa (A4)
HOY_BOGOTA = F.to_date(F.from_utc_timestamp(F.current_timestamp(), "America/Bogota"))
BRONZE = ruta("bronze")

LLAVES = {
    "GEO_ZONAS": "id_zona",
    "CLI_REMITENTES": "id_remitente",
    "OPE_CONDUCTORES": "cond_id",
    "TMS_ENVIOS": "id_envio",
    "GPS_RUTAS": "id_ruta",
    "CAL_DESTINATARIOS": "id_calificacion",
    "DIR_NOVEDADES": "id_novedad",
}
EXCLUSION = ("critica", "Exclusión del registro (error NULO_CRITICO)")

# COMMAND ----------

# MAGIC %md ## Utilidades: PII y lectura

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


def leer_bronze(tabla: str) -> DataFrame:
    df = spark.read.parquet(BRONZE + tabla).drop("anio", "mes", "dia")
    # Marcas de tiempo de negocio: valor de pared de Bogotá, sin zona
    for nombre, tipo in df.dtypes:
        if tipo == "timestamp" and not nombre.startswith("_"):
            df = df.withColumn(nombre, F.col(nombre).cast("timestamp_ntz"))
    return df


def ts(fecha: str, hora: str):
    """Fecha + hora (texto hh:mm:ss de Bronze) → TIMESTAMP_NTZ; nulo si falta alguna (R1)."""
    return F.when(
        F.col(fecha).isNotNull() & F.col(hora).isNotNull(),
        F.to_timestamp_ntz(F.concat(F.col(fecha).cast("string"), F.lit(" "), F.col(hora))),
    )


def seed(nombre: str) -> DataFrame:
    return spark.read.option("header", True).csv(f"{OPERACIONES}seeds/{nombre}.csv")


# COMMAND ----------

# MAGIC %md ## Proceso común de una tabla

# COMMAND ----------


def etiquetar_versiones(df: DataFrame, llave: str) -> DataFrame:
    """Marca cada fila de Bronze en `_version`:
    - DUPLICADO (A1): idéntica a otra en todas las columnas de la fuente.
    - VIGENTE: la más reciente de su llave.
    - REPROCESO (A2): otro contenido con la misma llave en el mismo lote de Bronze.
    - REEMPLAZADA: versión de un lote anterior (actualización normal de la carga incremental)."""
    fuente = [c for c in df.columns if not c.startswith("_")]
    w_exacto = Window.partitionBy(F.xxhash64(*fuente), llave).orderBy("_fecha_ingesta_utc")
    df = df.withColumn("_n", F.row_number().over(w_exacto))
    # Los duplicados exactos quedan al final para que nunca sean la versión vigente
    w_version = Window.partitionBy(llave).orderBy(
        (F.col("_n") > 1).asc(),
        F.col("fec_modificacion").desc(),
        F.col("_fecha_ingesta_utc").desc(),
    )
    return (
        df.withColumn("_rn", F.row_number().over(w_version))
        .withColumn("_lote_vigente", F.first("_id_lote").over(w_version))
        .withColumn(
            "_version",
            F.when(F.col("_n") > 1, "DUPLICADO")
            .when(F.col("_rn") == 1, "VIGENTE")
            .when(F.col("_id_lote") == F.col("_lote_vigente"), "REPROCESO")
            .otherwise("REEMPLAZADA"),
        )
        .drop("_n", "_rn", "_lote_vigente")
    )


def con_referencia(df: DataFrame, columna: str, dimension: str) -> DataFrame:
    """Integridad referencial (A5): `_ref_<columna>` es verdadero si la llave existe en la
    dimensión ya validada de Silver. La llave de la dimensión es única: no multiplica filas."""
    tabla = dimension.lower()
    ref = spark.table(f"{S}.{tabla}").select(
        F.col(LLAVES[dimension]).alias("_llave"), F.lit(True).alias(f"_ref_{columna}")
    )
    return df.join(ref, df[columna] == ref["_llave"], "left").drop("_llave")


def reemplazar_lote(nombre: str, datos: DataFrame, tabla: str) -> None:
    """Escribe las filas de este lote y tabla; si ya existían (reintento), las reemplaza."""
    destino = f"{OPS}.{nombre}"
    if spark.catalog.tableExists(destino):
        spark.sql(f"DELETE FROM {destino} WHERE id_lote = '{ID_LOTE}' AND tabla = '{tabla}'")
    datos.write.mode("append").saveAsTable(destino)


def ya_procesada(tabla: str) -> bool:
    destino = f"{OPS}.calidad_silver_tablas"
    return spark.catalog.tableExists(destino) and bool(
        spark.table(destino)
        .where((F.col("id_lote") == ID_LOTE) & (F.col("tabla") == tabla))
        .count()
    )


def procesar(
    tabla: str,
    comentario: str,
    estrategia: dict,
    transformar,
    reglas=(),
    referencias=(),
    avisos=(),
    al_guardar=lambda df: df,
) -> None:
    """Bronze → Silver de una tabla.

    - `transformar`: tipado, enriquecimiento y PII. Va antes que cualquier registro de errores,
      así la tabla de errores y la intermedia nunca guardan datos personales.
    - `reglas`: (código, motivo, condición de rechazo); una fila cae en la primera que incumple.
    - `referencias`: (columna, dimensión) para la integridad referencial.
    - `avisos`: se registran en errores pero la fila se conserva.
    """
    if ya_procesada(tabla):
        print(f"{tabla}: ya procesada en el lote {ID_LOTE}; no se repite")
        return
    llave = LLAVES[tabla]
    df = etiquetar_versiones(leer_bronze(tabla), llave)
    fuente = [c for c in df.columns if not c.startswith("_")]

    # Columnas nulas de cada fila tal como llegaron, antes de imputar: base del reporte de nulos
    # y de la exclusión por campo crítico (toda columna de la fuente sin otra estrategia)
    df = df.withColumn(
        "_nulas", F.array_compact(F.array(*[F.when(F.col(c).isNull(), F.lit(c)) for c in fuente]))
    )
    criticas = F.array(*[F.lit(c) for c in fuente if c not in estrategia])
    df = transformar(df)
    for columna, dimension in referencias:
        df = con_referencia(df, columna, dimension)

    reglas = [
        ("NULO_CRITICO", "Campo obligatorio nulo", F.arrays_overlap("_nulas", criticas)),
        *reglas,
        *[
            ("A5", f"{c} sin registro válido en la dimensión", F.col(f"_ref_{c}").isNull())
            for c, _ in referencias
        ],
    ]

    def primera(indice: int):
        """Código (0) o motivo (1) de la primera regla incumplida; nulo si la fila es válida."""
        cumplidas = [F.when(condicion, F.lit(r[indice])) for *r, condicion in reglas]
        motivo_a2 = ("A2", "Mismo identificador con otro contenido en el mismo lote")[indice]
        return F.when(F.col("_version") == "REPROCESO", motivo_a2).when(
            F.col("_version") == "VIGENTE", F.coalesce(*cumplidas)
        )

    intermedia = f"{OPS}.stg_silver_{tabla.lower()}"
    (
        df.withColumn("_regla", primera(0))
        .withColumn("_motivo_rechazo", primera(1))
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(intermedia)
    )
    etiquetada = spark.table(intermedia)
    vigentes = etiquetada.where("_version = 'VIGENTE'")
    validas = vigentes.where("_regla IS NULL")
    rechazadas = etiquetada.where("_regla IS NOT NULL")
    conteo = {r["_version"]: r["n"] for r in etiquetada.groupBy("_version").agg(
        F.count("*").alias("n")).collect()}  # fmt: skip
    n_rechazadas = rechazadas.count()

    # Un join que multiplica filas (por ejemplo, un catálogo con llaves repetidas) se detecta aquí
    repetidas = validas.groupBy(llave).count().where("count > 1").count()
    assert repetidas == 0, f"{tabla}: {repetidas} llaves repetidas antes de escribir Silver"

    def a_errores(filas: DataFrame, regla, motivo) -> DataFrame:
        columnas = [c for c in filas.columns if not c.startswith("_")]
        return filas.select(
            F.lit(ID_LOTE).alias("id_lote"),
            F.lit("silver").alias("capa"),
            F.lit(tabla).alias("tabla"),
            F.col(llave).cast("string").alias("clave_registro"),
            regla.alias("regla"),
            motivo.alias("motivo"),
            F.to_json(F.struct(*columnas)).alias("registro_original"),
            F.current_timestamp().alias("fecha_utc"),
        )

    errores = [a_errores(rechazadas, F.col("_regla"), F.col("_motivo_rechazo"))]
    errores += [
        a_errores(vigentes.where(condicion), F.lit(codigo), F.lit(motivo))
        for codigo, motivo, condicion in avisos
    ]
    reemplazar_lote("err_pipeline", reduce(DataFrame.unionByName, errores), tabla)

    destino = f"{S}.{tabla.lower()}"
    internas = [c for c in validas.columns if c.startswith("_")]
    (
        al_guardar(validas)
        .withColumn("bronze_fecha_ingesta_utc", F.col("_fecha_ingesta_utc"))
        .withColumn("bronze_id_lote", F.col("_id_lote"))
        .withColumn("silver_id_lote", F.lit(ID_LOTE))
        .withColumn("silver_procesado_utc", F.current_timestamp())
        .drop(*internas)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(destino)
    )
    spark.sql(f"COMMENT ON TABLE {destino} IS '{comentario}'")
    filas = spark.table(destino).count()

    # Reporte de calidad del lote
    ahora = datetime.now(UTC)
    n_vigentes = conteo.get("VIGENTE", 0)
    nulos = {
        r["columna"]: r["n"]
        for r in vigentes.select(F.explode("_nulas").alias("columna"))
        .groupBy("columna")
        .agg(F.count("*").alias("n"))
        .collect()
    }
    columnas = [
        (ID_LOTE, ahora, tabla, c, nulos.get(c, 0),
         round(100.0 * nulos.get(c, 0) / n_vigentes, 4) if n_vigentes else 0.0,
         *estrategia.get(c, EXCLUSION))
        for c in fuente
    ]  # fmt: skip
    reemplazar_lote(
        "calidad_silver_columnas",
        spark.createDataFrame(
            columnas,
            "id_lote string, fecha_utc timestamp, tabla string, columna string, nulos long, "
            "pct_nulos double, clasificacion string, estrategia string",
        ),
        tabla,
    )
    evaluados = filas + n_rechazadas
    resumen = (
        ID_LOTE, ahora, tabla, sum(conteo.values()), conteo.get("DUPLICADO", 0),
        conteo.get("REEMPLAZADA", 0), n_rechazadas, filas,
        round(100.0 * filas / evaluados, 4) if evaluados else 100.0,
    )  # fmt: skip
    # Se escribe al final: es la marca de que la tabla terminó (ya_procesada)
    reemplazar_lote(
        "calidad_silver_tablas",
        spark.createDataFrame(
            [resumen],
            "id_lote string, fecha_utc timestamp, tabla string, filas_bronze long, "
            "duplicados_exactos long, versiones_reemplazadas long, rechazados long, "
            "filas_silver long, pct_conformes double",
        ),
        tabla,
    )
    spark.sql(f"DROP TABLE IF EXISTS {intermedia}")
    print(f"{tabla}: {filas:,} filas en Silver · {n_rechazadas:,} rechazadas · {conteo}")


# COMMAND ----------

# MAGIC %md ## Dimensiones

# COMMAND ----------


def geo_zonas() -> None:
    """Zonas enriquecidas con ciudad y departamento (seed de ciudades)."""
    ciudades = seed("ciudades").select(
        F.col("id_ciudad").cast("smallint"), "nombre_ciudad", "departamento"
    )
    trafico = F.col("nivel_trafico_prom")
    procesar(
        "GEO_ZONAS",
        "Zonas de entrega con ciudad y departamento",
        {"barrio_referencia": ("no_critica", "Imputación: 'Sin referencia'")},
        lambda df: df.join(ciudades, "id_ciudad", "left").withColumn(
            "barrio_referencia", F.coalesce("barrio_referencia", F.lit("Sin referencia"))
        ),
        reglas=[
            (
                "CATALOGO",
                "id_ciudad fuera del catálogo de ciudades",
                F.col("nombre_ciudad").isNull(),
            ),
            ("RANGO", "nivel_trafico_prom fuera de 1 a 5", ~trafico.between(1, 5)),
        ],
    )


def cli_remitentes() -> None:
    """SLA numérico en horas (A7) y segmento de industria estandarizado."""
    # Las variantes difieren solo en mayúsculas ("Moto", "MOTO"): al normalizar la llave se
    # repiten y el join multiplicaría filas. Se deja una fila por variante normalizada.
    segmentos = (
        seed("segmentos_cliente")
        .select(F.lower(F.trim("variante_fuente")).alias("_variante"), "segmento")
        .dropDuplicates(["_variante"])
    )
    sla = F.regexp_extract("sla_entrega_horas", r"^\s*(\d+)\s*(h|hrs|horas)?\s*$", 1)
    es_texto = ~F.col("sla_entrega_horas").rlike(r"^\s*\d+\s*$")
    procesar(
        "CLI_REMITENTES",
        "Remitentes con SLA en horas y segmento estandarizado",
        {},
        lambda df: (
            df.withColumn("ind_sla_texto", es_texto.cast("int"))
            .withColumn("sla_entrega_horas", F.when(sla == "", None).otherwise(sla).cast("int"))
            .withColumn("_variante", F.lower(F.trim("tipo_cliente")))
            .join(segmentos, "_variante", "left")
            .drop("_variante")
            .withColumn("segmento", F.coalesce("segmento", F.lit("Otro")))
            .withColumn("activo", F.col("activo").cast("boolean"))
        ),
        reglas=[
            (
                "A7",
                "sla_entrega_horas no convertible a horas",
                F.col("sla_entrega_horas").isNull(),
            )
        ],
    )


def ope_conductores() -> None:
    """PII seudonimizada antes de cualquier validación; vehículo en catálogo controlado."""
    vehiculos = (
        seed("tipos_vehiculo")
        .select(
            F.lower(F.trim("variante_fuente")).alias("_variante"),
            F.col("categoria").alias("vehiculo"),
        )
        .dropDuplicates(["_variante"])
    )

    def transformar(df: DataFrame) -> DataFrame:
        df = (
            df.withColumn("nomb_cond_hmac", hmac_sha256("nomb_cond"))
            .withColumn("apell_cond_hmac", hmac_sha256("apell_cond"))
            .withColumn(
                "nombre_enmascarado",
                F.concat_ws(" ", enmascarar("nomb_cond"), enmascarar("apell_cond")),
            )
            .withColumn("num_doc_hmac", hmac_sha256("num_doc_hash"))
            .drop("nomb_cond", "apell_cond", "num_doc_hash")
            .withColumn("_variante", F.lower(F.trim("tip_vehiculo")))
            .join(vehiculos, "_variante", "left")
            .drop("_variante")
            .withColumn("ind_calific_nula", F.col("calific_promedio_acum").isNull().cast("int"))
            .withColumn("activo", F.col("activo").cast("boolean"))
        )
        return con_referencia(df, "cod_zona_asignada", "GEO_ZONAS")

    procesar(
        "OPE_CONDUCTORES",
        "Conductores sin PII directa (HMAC y enmascarado)",
        {
            "calific_promedio_acum": (
                "no_critica",
                "Indicador binario ind_calific_nula; se conserva nulo",
            )
        },
        transformar,
        reglas=[
            (
                "CATALOGO",
                "tip_vehiculo fuera del catálogo controlado",
                F.col("vehiculo").isNull(),
            )
        ],
        # La zona asignada es una referencia lógica (no FK): se registra sin excluir al conductor
        avisos=[
            (
                "A5",
                "cod_zona_asignada sin zona (se conserva)",
                F.col("_ref_cod_zona_asignada").isNull(),
            )
        ],
    )


# COMMAND ----------

# MAGIC %md ## Hechos

# COMMAND ----------


def verificar_zona_horaria() -> None:
    """La marca máxima leída de Bronze debe ser exactamente la marca de agua que guardó Data
    Factory (mismo valor de pared de Bogotá). Si no, todas las horas quedarían desplazadas."""
    marca_adf = spark.read.json(f"{OPERACIONES}marcas_agua/TMS_ENVIOS.json").first()["marca_agua"]
    marca_spark = (
        leer_bronze("TMS_ENVIOS")
        .agg(F.date_format(F.max("fec_modificacion"), "yyyy-MM-dd'T'HH:mm:ss"))
        .first()[0]
    )
    assert marca_spark == marca_adf, (
        f"Zona horaria desplazada: Spark {marca_spark}, ADF {marca_adf}"
    )
    print(f"Zona horaria correcta: marca máxima {marca_spark} = marca de agua de Data Factory")


def tms_envios() -> None:
    """Marcas de tiempo (R1), intentos (R5), motivo legible (R6) y anomalías A3 a A10."""
    verificar_zona_horaria()
    motivos = seed("motivos_fallo").select(
        F.col("motivo_fallo_cod").alias("_motivo"), F.col("descripcion").alias("motivo_fallo_desc")
    )
    sin_intento1 = ("estructural", "Permitido: aún sin intento")
    sin_intento2 = ("estructural", "Permitido: sin segundo intento")

    def transformar(df: DataFrame) -> DataFrame:
        return (
            df.withColumn("ts_recepcion", ts("fec_recepcion", "hra_recepcion"))
            .withColumn("ts_intento1", ts("fec_intento1", "hra_intento1"))
            .withColumn("ts_intento2", ts("fec_intento2", "hra_intento2"))
            .withColumn(
                "motivo_fallo_cod",
                F.upper(F.regexp_replace(F.trim("motivo_fallo_cod"), r"\s+", "_")),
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

    procesar(
        "TMS_ENVIOS",
        "Envíos limpios, tipados y con integridad referencial",
        {
            "peso_kg": ("no_critica", "Indicador binario ind_peso_nulo; se conserva nulo"),
            "fec_intento1": sin_intento1,
            "hra_intento1": sin_intento1,
            "resultado_intento1": sin_intento1,
            "fec_intento2": sin_intento2,
            "hra_intento2": sin_intento2,
            "resultado_intento2": sin_intento2,
            "fec_entrega_real": (
                "estructural",
                "Permitido: no entregado (A10 si el estado es Entregado)",
            ),
            "motivo_fallo_cod": ("estructural", "Permitido: sin intento fallido"),
        },
        transformar,
        reglas=[
            (
                "A4",
                "fec_recepcion fuera de rango (antes de 2016 o futura)",
                (F.col("fec_recepcion") < F.lit(FECHA_MINIMA))
                | (F.col("fec_recepcion") > HOY_BOGOTA),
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
        referencias=[
            ("cond_id", "OPE_CONDUCTORES"),
            ("id_zona_destino", "GEO_ZONAS"),
            ("id_remitente", "CLI_REMITENTES"),
        ],
    )


def gps_rutas() -> None:
    """Marcas de tiempo de la ruta y anomalías A4 y A9."""
    procesar(
        "GPS_RUTAS",
        "Rutas GPS válidas con marcas de tiempo",
        {
            "consumo_combustible": (
                "no_critica",
                "Indicador binario ind_consumo_nulo; se conserva nulo",
            )
        },
        lambda df: (
            df.withColumn("ts_inicio", ts("fec_ruta", "hra_inicio"))
            .withColumn("ts_fin", ts("fec_ruta", "hra_fin"))
            .withColumn("ind_consumo_nulo", F.col("consumo_combustible").isNull().cast("int"))
        ),
        reglas=[
            (
                "A4",
                "fec_ruta fuera de rango (antes de 2016 o futura)",
                (F.col("fec_ruta") < F.lit(FECHA_MINIMA)) | (F.col("fec_ruta") > HOY_BOGOTA),
            ),
            ("A9", "hra_fin igual o anterior a hra_inicio", F.col("ts_fin") <= F.col("ts_inicio")),
            ("A9", "km_recorridos igual a cero", F.col("km_recorridos") <= 0),
        ],
        referencias=[("cond_id", "OPE_CONDUCTORES")],
    )


def cal_destinatarios() -> None:
    """PII redactada antes de validar (A11), puntaje fuera de rango (A8) y huérfanos (A5)."""
    procesar(
        "CAL_DESTINATARIOS",
        "Calificaciones con comentarios sin PII",
        {
            "comentario_texto": ("no_critica", "Imputación: 'Sin comentario'"),
            "canal_calificacion": ("no_critica", "Imputación: 'Desconocido'"),
        },
        lambda df: (
            df.withColumn("_redactado", redactar("comentario_texto"))
            .withColumn(
                "ind_pii_detectada",
                F.coalesce(
                    (F.col("_redactado") != F.col("comentario_texto")).cast("int"), F.lit(0)
                ),
            )
            .withColumn("comentario_texto", F.coalesce("_redactado", F.lit("Sin comentario")))
            .drop("_redactado")
            .withColumn(
                "canal_calificacion", F.coalesce("canal_calificacion", F.lit("Desconocido"))
            )
            .withColumn("ind_puntaje_invalido", (~F.col("puntaje_1_5").between(1, 5)).cast("int"))
        ),
        referencias=[("id_envio", "TMS_ENVIOS")],
        avisos=[
            (
                "A8",
                "puntaje_1_5 fuera de 1 a 5 (se conserva como nulo)",
                F.col("ind_puntaje_invalido") == 1,
            )
        ],
        # El puntaje original queda en la tabla de errores; en Silver pasa a nulo
        al_guardar=lambda df: df.withColumn(
            "puntaje_1_5",
            F.when(F.col("ind_puntaje_invalido") == 1, None).otherwise(F.col("puntaje_1_5")),
        ),
    )


def dir_novedades() -> None:
    """Agente seudonimizado y texto redactado antes de validar; tipo de novedad del catálogo."""
    tipos = seed("tipos_novedad").select(
        F.col("tip_novedad").alias("_tipo"),
        F.col("descripcion").alias("tip_novedad_desc"),
        (F.col("es_devolucion") == "1").alias("es_devolucion"),
    )
    procesar(
        "DIR_NOVEDADES",
        "Novedades con agente seudonimizado y texto sin PII",
        {"desc_novedad": ("no_critica", "Imputación: 'Sin descripción'")},
        lambda df: (
            df.withColumn("id_agente_hmac", hmac_sha256(F.col("id_agente_registro").cast("string")))
            .drop("id_agente_registro")
            .withColumn("_redactado", redactar("desc_novedad"))
            .withColumn(
                "ind_pii_detectada",
                F.coalesce((F.col("_redactado") != F.col("desc_novedad")).cast("int"), F.lit(0)),
            )
            .withColumn("desc_novedad", F.coalesce("_redactado", F.lit("Sin descripción")))
            .drop("_redactado")
            .join(tipos, F.col("tip_novedad") == F.col("_tipo"), "left")
            .drop("_tipo")
            .withColumn("requiere_accion", F.col("requiere_accion").cast("boolean"))
        ),
        reglas=[("CATALOGO", "tip_novedad fuera del catálogo", F.col("tip_novedad_desc").isNull())],
        referencias=[("id_envio", "TMS_ENVIOS")],
    )


# COMMAND ----------

# MAGIC %md ## Errores de Bronze en la tabla única de errores

# COMMAND ----------


def cargar_errores_bronze() -> None:
    """Errores que Data Factory registró en JSON (operaciones/errores_pipeline/)."""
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
    bronze_err.createOrReplaceTempView("bronze_err")
    spark.sql(f"""
        MERGE INTO {OPS}.err_pipeline AS t
        USING bronze_err AS s
        ON t.capa = 'bronze' AND t.id_lote = s.id_lote AND t.tabla = s.tabla AND t.regla = s.regla
        WHEN NOT MATCHED THEN INSERT *
    """)


# COMMAND ----------

# MAGIC %md ## Ejecución: una tarea por tabla con dependencias explícitas

# COMMAND ----------

tareas = Ejecutor("silver")
tareas.ejecutar("GEO_ZONAS", geo_zonas)
tareas.ejecutar("CLI_REMITENTES", cli_remitentes)
tareas.ejecutar("OPE_CONDUCTORES", ope_conductores, ["GEO_ZONAS"])
tareas.ejecutar("GPS_RUTAS", gps_rutas, ["OPE_CONDUCTORES"])
tareas.ejecutar("TMS_ENVIOS", tms_envios, ["GEO_ZONAS", "CLI_REMITENTES", "OPE_CONDUCTORES"])
tareas.ejecutar("CAL_DESTINATARIOS", cal_destinatarios, ["TMS_ENVIOS"])
tareas.ejecutar("DIR_NOVEDADES", dir_novedades, ["TMS_ENVIOS"])

try:
    cargar_errores_bronze()
except Exception as error:  # sin carpeta de errores todavía: nada que cargar
    print(f"Sin errores de Bronze que cargar: {resumir(error, 120)}")

# COMMAND ----------

# La tabla de calidad no existe si todas las tareas fallaron en la primera ejecución
totales = {"filas": 0, "rechazados": 0}
if spark.catalog.tableExists(f"{OPS}.calidad_silver_tablas"):
    calidad = spark.table(f"{OPS}.calidad_silver_tablas").where(F.col("id_lote") == ID_LOTE)
    totales = calidad.agg(
        F.coalesce(F.sum("filas_silver"), F.lit(0)).alias("filas"),
        F.coalesce(F.sum("rechazados"), F.lit(0)).alias("rechazados"),
    ).first()
    display(calidad.orderBy("tabla"))

# COMMAND ----------

display(
    spark.sql(f"""
    SELECT tabla, regla, motivo, COUNT(*) AS registros
    FROM {OPS}.err_pipeline
    WHERE id_lote = '{ID_LOTE}' OR capa = 'bronze'
    GROUP BY tabla, regla, motivo
    ORDER BY tabla, registros DESC
""")
)

# COMMAND ----------

print(f"Silver terminado en {(datetime.now(UTC) - INICIO).seconds} s · lote {ID_LOTE}")
tareas.cerrar("silver_transformar", filas=totales["filas"], rechazados=totales["rechazados"])

# Databricks notebook source
# MAGIC %md
# MAGIC # Validación de volúmenes de Bronze (paso 4.3)
# MAGIC
# MAGIC Se ejecuta entre Bronze y Silver. Dos controles distintos:
# MAGIC
# MAGIC 1. **Conciliación:** las filas que Data Factory registró en el log de cada tabla deben
# MAGIC    existir en su archivo Parquet. Si no coinciden, la ingesta está incompleta y el pipeline
# MAGIC    se detiene.
# MAGIC 2. **Anomalía de volumen:** el total del lote se compara con el promedio de las últimas 7
# MAGIC    ejecuciones. Si difiere más de 30 %, se publica una alerta diferenciada y el pipeline
# MAGIC    **continúa**: un volumen atípico puede ser real (picos de noviembre y diciembre).
# MAGIC
# MAGIC La carga inicial no entra en el promedio: copia todo el histórico y no es comparable con un
# MAGIC lote incremental. Cada resultado queda en `operaciones.control_volumen`.

# COMMAND ----------

# MAGIC %run ../operacion/utilidades

# COMMAND ----------

from pyspark.sql import functions as F

UMBRAL_PCT = 30.0
VENTANA = 7  # ejecuciones anteriores que forman el promedio
MINIMO_HISTORIAL = 3  # con menos, el promedio no es representativo
BRONZE = ruta("bronze")

# Esquema explícito: los logs de la Fase 3 no tienen id_lote_maestro
logs = spark.read.schema(
    "id_lote string, id_lote_maestro string, tabla string, estado string, filas string, "
    "marca_desde string, archivo string, registrado_utc string"
).json(f"{OPERACIONES}logs_ingesta/*/*/*/*.json")
logs = logs.where("tabla IS NOT NULL").select(
    # Un lote del maestro puede sumar varias ejecuciones de Bronze si hubo reintentos
    F.when(F.coalesce("id_lote_maestro", F.lit("-")) != "-", F.col("id_lote_maestro"))
    .otherwise(F.col("id_lote"))
    .alias("lote"),
    "tabla",
    F.col("filas").cast("long").alias("filas"),
    F.col("marca_desde").startswith("1900").alias("carga_inicial"),
    "archivo",
    "registrado_utc",
)

# COMMAND ----------

# MAGIC %md ## 1. Conciliación del lote

# COMMAND ----------

actual = logs.where(F.col("lote") == ID_LOTE).collect()
diferencias = []
for fila in actual:
    if fila["filas"]:
        escritas = spark.read.parquet(BRONZE + fila["archivo"].removeprefix("bronze/")).count()
        print(f"{fila['tabla']}: log {fila['filas']:,} · Parquet {escritas:,}")
        if escritas != fila["filas"]:
            diferencias.append(f"{fila['tabla']}: log {fila['filas']}, Parquet {escritas}")
if not actual:
    diferencias.append("Bronze no registró ningún log para este lote")

# COMMAND ----------

# MAGIC %md ## 2. Volumen contra las últimas ejecuciones

# COMMAND ----------

anteriores = (
    logs.where(F.col("lote") != ID_LOTE)
    .groupBy("lote")
    .agg(
        F.sum("filas").alias("filas"),
        F.max("registrado_utc").alias("registrado_utc"),
        F.max("carga_inicial").alias("carga_inicial"),
    )
    .where("NOT carga_inicial")
    .orderBy(F.col("registrado_utc").desc())
    .limit(VENTANA)
    .collect()
)
filas = sum(f["filas"] for f in actual)
carga_inicial = any(f["carga_inicial"] for f in actual)
promedio = sum(a["filas"] for a in anteriores) / len(anteriores) if anteriores else 0.0
# Si las ejecuciones previas no trajeron filas, cualquier fila nueva es una desviación de 100 %
desviacion = 100.0 if filas else 0.0
if promedio:
    desviacion = round((filas / promedio - 1) * 100, 2)

if carga_inicial:
    estado = "CARGA_INICIAL"
elif len(anteriores) < MINIMO_HISTORIAL:
    estado = "SIN_HISTORIAL"
else:
    estado = "ANOMALIA" if abs(desviacion) > UMBRAL_PCT else "NORMAL"
print(f"Lote: {filas:,} filas · promedio {promedio:,.1f} · desviación {desviacion} % · {estado}")

control = spark.createDataFrame(
    [
        (
            ID_LOTE,
            datetime.now(UTC),
            filas,
            round(promedio, 2),
            len(anteriores),
            desviacion,
            UMBRAL_PCT,
            estado,
            "; ".join(diferencias) or "OK",
        )
    ],
    "id_lote string, fecha_utc timestamp, filas_lote long, promedio_previo double, "
    "ejecuciones_previas int, desviacion_pct double, umbral_pct double, estado string, "
    "conciliacion string",
)
destino = f"{OPS}.control_volumen"
if spark.catalog.tableExists(destino):
    spark.sql(f"DELETE FROM {destino} WHERE id_lote = '{ID_LOTE}'")
control.write.mode("append").saveAsTable(destino)
display(control)

# COMMAND ----------

datos = {
    "filas": filas,
    "promedio": round(promedio, 1),
    "ejecuciones_previas": len(anteriores),
    "desviacion_pct": desviacion,
    "volumen": estado,
    "alerta_volumen": "SI" if estado == "ANOMALIA" else "NO",
}
if diferencias:
    mensaje = f"Bronze no concilia con su log: {'; '.join(diferencias)}"
    registrar_fallo("bronze", "validar_volumen", mensaje)
    publicar_estado("validar_volumen", "ERROR", mensaje, reintentar=False, **datos)
    raise AssertionError(mensaje)
if estado == "ANOMALIA":
    registrar_fallo(
        "bronze",
        "validar_volumen",
        f"Anomalía de volumen: {filas} filas contra un promedio de {promedio:.1f} "
        f"({desviacion} %); el pipeline continúa",
    )
publicar_estado("validar_volumen", "OK", **datos)

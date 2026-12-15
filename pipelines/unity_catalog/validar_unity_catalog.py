# Databricks notebook source
# MAGIC %md
# MAGIC # Validación de Unity Catalog (paso 3.7)
# MAGIC
# MAGIC Comprueba, con la identidad del Access Connector y los permisos de Unity Catalog, que:
# MAGIC
# MAGIC 1. Existen las 4 ubicaciones externas del entorno y la de Bronze es de solo lectura.
# MAGIC 2. Databricks lee el Parquet de Bronze y cuadra con los logs de ingesta de Data Factory.
# MAGIC 3. Escribir en Bronze está bloqueado (solo Data Factory escribe ahí).
# MAGIC 4. Una tabla administrada de `silver` se guarda en el contenedor `silver`.
# MAGIC
# MAGIC Termina con error si alguna comprobación falla. Se despliega con Terraform desde
# MAGIC `pipelines/unity_catalog/validar_unity_catalog.py`.

# COMMAND ----------

dbutils.widgets.text("entorno", "dev")
ENTORNO = dbutils.widgets.get("entorno")
CATALOGO = f"logitrack_{ENTORNO}"
TABLAS = [
    "TMS_ENVIOS",
    "CAL_DESTINATARIOS",
    "DIR_NOVEDADES",
    "GPS_RUTAS",
    "OPE_CONDUCTORES",
    "GEO_ZONAS",
    "CLI_REMITENTES",
]

resultados = []


def registrar(comprobacion: str, ok: bool, detalle: str) -> None:
    resultados.append((comprobacion, "OK" if ok else "FALLA", detalle))
    print(f"[{'OK' if ok else 'FALLA'}] {comprobacion}: {detalle}")


# COMMAND ----------

# MAGIC %md ## 1. Ubicaciones externas

# COMMAND ----------

ubicaciones = {
    fila["name"]: fila
    for fila in spark.sql("SHOW EXTERNAL LOCATIONS").collect()
    if fila["name"].endswith(f"_{ENTORNO}")
}
for contenedor in ["bronze", "silver", "gold", "operaciones"]:
    nombre = f"el_{contenedor}_{ENTORNO}"
    registrar(
        f"Ubicación {nombre}",
        nombre in ubicaciones,
        ubicaciones.get(nombre, {"url": "no existe"})["url"],
    )

detalle_bronze = spark.sql(f"DESCRIBE EXTERNAL LOCATION el_bronze_{ENTORNO}").collect()[0].asDict()
if "read_only" in detalle_bronze:
    solo_lectura = str(detalle_bronze["read_only"]).lower() == "true"
    registrar("Bronze de solo lectura", solo_lectura, f"read_only={detalle_bronze['read_only']}")
else:
    print("DESCRIBE no devuelve read_only en este runtime: lo prueba la comprobación 3.")

URL = {
    c: ubicaciones[f"el_{c}_{ENTORNO}"]["url"].rstrip("/") + "/" for c in ["bronze", "operaciones"]
}
display(spark.sql("SHOW EXTERNAL LOCATIONS"))

# COMMAND ----------

# MAGIC %md ## 2. Lectura de Bronze conciliada con los logs de ingesta

# COMMAND ----------

from pyspark.sql import functions as F

logs = (
    spark.read.json(URL["operaciones"] + "logs_ingesta/")
    .where(F.col("tabla").isNotNull() & (F.col("estado") == "OK"))
    .groupBy("tabla")
    .agg(F.sum(F.col("filas").cast("long")).alias("filas_log"))
)
filas_log = {fila["tabla"]: fila["filas_log"] for fila in logs.collect()}

conciliacion = []
for tabla in TABLAS:
    filas_bronze = spark.read.parquet(URL["bronze"] + tabla).count()
    esperado = filas_log.get(tabla, 0)
    conciliacion.append((tabla, filas_bronze, esperado, filas_bronze == esperado))
    registrar(
        f"Bronze {tabla}",
        filas_bronze == esperado,
        f"{filas_bronze:,} filas en Parquet; {esperado:,} en logs",
    )

display(
    spark.createDataFrame(
        conciliacion, "tabla string, filas_bronze long, filas_logs long, cuadra boolean"
    )
)

# COMMAND ----------

# MAGIC %md ## 3. Escritura en Bronze bloqueada

# COMMAND ----------

try:
    dbutils.fs.put(URL["bronze"] + "_prueba_unity_catalog.txt", "no debería escribirse", True)
    registrar("Escritura en Bronze bloqueada", False, "se pudo escribir: revisar read_only y roles")
    dbutils.fs.rm(URL["bronze"] + "_prueba_unity_catalog.txt")
except Exception as error:  # se espera un error de permisos
    registrar("Escritura en Bronze bloqueada", True, str(error).splitlines()[0][:150])

# COMMAND ----------

# MAGIC %md ## 4. Tabla administrada en Silver

# COMMAND ----------

tabla_prueba = f"{CATALOGO}.silver._prueba_unity_catalog"
spark.sql(
    f"CREATE OR REPLACE TABLE {tabla_prueba} AS SELECT 1 AS ok, current_timestamp() AS creada"
)
ubicacion = spark.sql(f"DESCRIBE DETAIL {tabla_prueba}").collect()[0]["location"]
registrar(
    "Tabla administrada en el contenedor silver", ubicacion.startswith("abfss://silver@"), ubicacion
)
spark.sql(f"DROP TABLE {tabla_prueba}")

# COMMAND ----------

# MAGIC %md ## Resumen

# COMMAND ----------

display(spark.createDataFrame(resultados, "comprobacion string, estado string, detalle string"))
fallas = [r for r in resultados if r[1] == "FALLA"]
if fallas:
    raise AssertionError(f"{len(fallas)} comprobación(es) fallida(s): {[f[0] for f in fallas]}")
print(f"Unity Catalog validado: {len(resultados)} comprobaciones correctas.")

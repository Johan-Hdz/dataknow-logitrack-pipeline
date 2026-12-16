# Databricks notebook source
# MAGIC %md
# MAGIC # Resumen de la ejecución (paso 4.3)
# MAGIC
# MAGIC Última tarea del pipeline: solo corre si todas las anteriores terminaron bien. Reúne los
# MAGIC registros por capa, la duración, los rechazados y las alertas de calidad del lote, los
# MAGIC guarda en `operaciones.ejecuciones_pipeline` y los publica para el correo de resumen diario.

# COMMAND ----------

# MAGIC %run ../operacion/utilidades

# COMMAND ----------

from pyspark.sql import functions as F


def uno(consulta: str):
    return spark.sql(consulta).first()[0]


lote = f"id_lote = '{ID_LOTE}'"
estado_gold = spark.read.json(f"{OPERACIONES}estado_tareas/{ID_LOTE}/gold_transformar.json").first()

filas_bronze = uno(f"SELECT coalesce(max(filas_lote), 0) FROM {OPS}.control_volumen WHERE {lote}")
volumen = uno(f"SELECT coalesce(max(estado), '-') FROM {OPS}.control_volumen WHERE {lote}")
silver = spark.sql(f"""
    SELECT coalesce(sum(filas_silver), 0) AS filas, coalesce(sum(rechazados), 0) AS rechazados,
           coalesce(sum(filas_silver) * 100.0 / sum(filas_silver + rechazados), 100) AS conformes
    FROM {OPS}.calidad_silver_tablas WHERE {lote}
""").first()
pruebas = spark.sql(f"""
    SELECT count(*) AS total, coalesce(sum(CAST(resultado = 'APROBADA' AS INT)), 0) AS aprobadas
    FROM {OPS}.pruebas_calidad WHERE {lote}
""").first()
# Una alerta de calidad por cada regla incumplida en una tabla (no por registro), más las pruebas
# no aprobadas y la anomalía de volumen
reglas = uno(f"""
    SELECT count(DISTINCT tabla, regla) FROM {OPS}.err_pipeline
    WHERE {lote} AND regla <> 'FALLO_TAREA'
""")
alertas = int(reglas) + int(pruebas["total"] - pruebas["aprobadas"]) + int(volumen == "ANOMALIA")
fallos_recuperados = uno(f"""
    SELECT count(*) FROM {OPS}.err_pipeline
    WHERE {lote} AND regla = 'FALLO_TAREA' AND motivo NOT LIKE 'Anomalía de volumen%'
""")

# COMMAND ----------

fin = datetime.now(UTC)
try:  # pipeline().TriggerTime trae 7 decimales; fromisoformat admite 6
    inicio = datetime.fromisoformat(INICIO_UTC[:19]).replace(tzinfo=UTC)
except ValueError:  # ejecución manual del notebook, sin pipeline maestro
    inicio = INICIO
duracion_s = int((fin - inicio).total_seconds())

resumen = spark.createDataFrame(
    [
        (
            ID_LOTE,
            inicio,
            fin,
            duracion_s,
            int(filas_bronze),
            int(silver["filas"]),
            int(estado_gold["filas"]),
            int(silver["rechazados"]),
            round(float(silver["conformes"]), 4),
            int(pruebas["total"]),
            int(pruebas["aprobadas"]),
            alertas,
            volumen,
            int(fallos_recuperados),
            "EXITOSA",
        )
    ],
    "id_lote string, inicio_utc timestamp, fin_utc timestamp, duracion_s long, "
    "filas_bronze long, filas_silver long, filas_gold long, rechazados long, "
    "pct_conformes double, pruebas long, pruebas_aprobadas long, alertas_calidad long, "
    "volumen string, fallos_recuperados long, estado string",
)
destino = f"{OPS}.ejecuciones_pipeline"
if spark.catalog.tableExists(destino):
    spark.sql(f"DELETE FROM {destino} WHERE {lote}")
resumen.write.mode("append").saveAsTable(destino)
display(spark.table(destino).orderBy(F.col("fin_utc").desc()))

# COMMAND ----------


def miles(n) -> str:
    return f"{int(n):,}".replace(",", " ")


publicar_estado(
    "resumen_ejecucion",
    "OK",
    registros=(
        f"Bronze {miles(filas_bronze)} | Silver {miles(silver['filas'])} | "
        f"Gold {miles(estado_gold['filas'])}"
    ),
    duracion_total=f"{duracion_s // 60} min {duracion_s % 60} s",
    rechazados=miles(silver["rechazados"]),
    pruebas=f"{pruebas['aprobadas']} de {pruebas['total']} aprobadas",
    alertas_calidad=alertas,
    volumen=volumen,
)
print(f"Resumen publicado · lote {ID_LOTE}")

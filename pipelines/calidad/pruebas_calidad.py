# Databricks notebook source
# MAGIC %md
# MAGIC # Pruebas de calidad de datos (pasos 3.12 y 4.2)
# MAGIC
# MAGIC Nueve verificaciones automatizadas (validaciones propias en PySpark) sobre Silver y Gold.
# MAGIC Cada ejecución guarda el resultado en `operaciones.pruebas_calidad` con estado `APROBADA` o
# MAGIC `FALLIDA`, valor observado y umbral. Si alguna falla, el notebook termina con error para que
# MAGIC la orquestación lo notifique. Una prueba fallida no se reintenta: con los mismos datos, el
# MAGIC resultado sería el mismo.

# COMMAND ----------

# MAGIC %run ../operacion/utilidades

# COMMAND ----------

PESOS_SCORE = [0.35, 0.20, 0.20, 0.15, 0.10]  # R7
resultados: list[tuple] = []


def prueba(codigo: str, capa: str, descripcion: str, consulta: str, umbral: str, aprobada) -> None:
    """Ejecuta una consulta de un valor y evalúa la condición de aprobación. Si la consulta no se
    puede ejecutar, esa prueba queda como ERROR y las demás continúan."""
    try:
        if SIMULAR_FALLO.lower() == codigo.lower():
            raise RuntimeError(f"Fallo simulado en {codigo} (parámetro simular_fallo)")
        valor = spark.sql(consulta).first()[0]
        estado = "APROBADA" if aprobada(valor) else "FALLIDA"
    except Exception as error:  # se captura todo: las demás pruebas deben ejecutarse
        valor, estado = resumir(error, 200), "ERROR"
    resultados.append((codigo, capa, descripcion, str(valor), umbral, estado))
    print(f"[{estado}] {codigo} {descripcion}: {valor} (umbral {umbral})")


# COMMAND ----------

prueba(
    "Q1",
    "silver",
    "id_envio único en tms_envios",
    f"SELECT count(*) - count(DISTINCT id_envio) FROM {S}.tms_envios",
    "0",
    lambda v: v == 0,
)
prueba(
    "Q2",
    "gold",
    "Cero huérfanos de cond_id, id_remitente e id_zona_destino en fact_envios",
    f"""SELECT count(*) FROM {G}.fact_envios f
        LEFT JOIN {G}.dim_conductores c USING (cond_id)
        LEFT JOIN {G}.dim_remitentes r USING (id_remitente)
        LEFT JOIN {G}.dim_zonas z ON f.id_zona_destino = z.id_zona
        WHERE c.cond_id IS NULL OR r.id_remitente IS NULL OR z.id_zona IS NULL""",
    "0",
    lambda v: v == 0,
)
prueba(
    "Q3",
    "silver",
    "fec_entrega_real ≥ ts_recepcion",
    f"SELECT count(*) FROM {S}.tms_envios WHERE fec_entrega_real < ts_recepcion",
    "0",
    lambda v: v == 0,
)
prueba(
    "Q4",
    "silver",
    "puntaje_1_5 dentro de 1 a 5 (los inválidos quedan nulos con indicador)",
    f"SELECT count(*) FROM {S}.cal_destinatarios WHERE NOT puntaje_1_5 BETWEEN 1 AND 5",
    "0",
    lambda v: v == 0,
)
prueba(
    "Q5",
    "silver",
    "Estado Entregado implica fec_entrega_real y un intento realizado",
    f"""SELECT count(*) FROM {S}.tms_envios WHERE estado_final = 'Entregado'
        AND (fec_entrega_real IS NULL OR num_intentos = 0)""",
    "0",
    lambda v: v == 0,
)
prueba(
    "Q6a",
    "silver",
    "Nulos en columnas críticas de tms_envios",
    f"""SELECT count(*) FROM {S}.tms_envios
        WHERE id_envio IS NULL OR id_remitente IS NULL OR cond_id IS NULL
           OR id_zona_destino IS NULL OR fec_recepcion IS NULL OR ts_recepcion IS NULL
           OR estado_final IS NULL OR vr_declarado IS NULL""",
    "0",
    lambda v: v == 0,
)
prueba(
    "Q6b",
    "silver",
    "% máximo de nulos en columnas no críticas",
    f"""SELECT coalesce(max(pct_nulos), 0) FROM {OPS}.calidad_silver_columnas
        WHERE clasificacion = 'no_critica'
          AND id_lote = (SELECT max_by(id_lote, fecha_utc) FROM {OPS}.calidad_silver_columnas)""",
    "≤ 8 %",
    lambda v: v <= 8,
)
prueba(
    "Q7",
    "gold",
    "score_desempeno entre 0 y 1 y pesos que suman 1,00",
    f"""SELECT count(*) FROM {G}.fact_desempeno_conductor
        WHERE score_desempeno NOT BETWEEN 0 AND 1 OR score_desempeno IS NULL""",
    f"0 fuera de rango; suma de pesos = {round(sum(PESOS_SCORE), 2)}",
    lambda v: v == 0 and round(sum(PESOS_SCORE), 2) == 1.0,
)
prueba(
    "Q8",
    "gold",
    "Filas de fact_envios = envíos válidos de Silver",
    f"""SELECT (SELECT count(*) FROM {G}.fact_envios) - (SELECT count(*) FROM {S}.tms_envios)""",
    "0",
    lambda v: v == 0,
)
prueba(
    "Q9",
    "gold",
    "Sin PII directa: ninguna columna de nombres en Silver ni Gold",
    f"""SELECT count(*) FROM {CATALOGO}.information_schema.columns
        WHERE table_schema IN ('silver', 'gold')
          AND column_name IN ('nomb_cond', 'apell_cond', 'num_doc_hash', 'id_agente_registro')""",
    "0",
    lambda v: v == 0,
)

# COMMAND ----------

ahora = datetime.now(UTC)
df = spark.createDataFrame(
    [(ID_LOTE, ahora, *r) for r in resultados],
    "id_lote string, fecha_utc timestamp, prueba string, capa string, descripcion string, "
    "valor_observado string, umbral string, resultado string",
)
destino = f"{OPS}.pruebas_calidad"
if spark.catalog.tableExists(destino):
    spark.sql(f"DELETE FROM {destino} WHERE id_lote = '{ID_LOTE}'")
df.write.mode("append").saveAsTable(destino)
display(df.select("prueba", "capa", "descripcion", "valor_observado", "umbral", "resultado"))

# COMMAND ----------

malas = [r for r in resultados if r[5] != "APROBADA"]
mensaje = " | ".join(f"{r[0]} {r[2]}: {r[3]} (umbral {r[4]}, {r[5]})" for r in malas)
for r in malas:
    registrar_fallo("calidad", f"{r[0]} {r[2]}", f"{r[5]}: {r[3]} (umbral {r[4]})")
publicar_estado(
    "pruebas_calidad",
    "ERROR" if malas else "OK",
    f"Pruebas de calidad no aprobadas: {mensaje}" if malas else "",
    # Solo vale la pena reintentar si alguna prueba no se pudo ejecutar
    reintentar=any(r[5] == "ERROR" for r in malas),
    pruebas=len(resultados),
    aprobadas=len(resultados) - len(malas),
    fallidas=len(malas),
)
if malas:
    raise AssertionError(f"Pruebas de calidad no aprobadas: {mensaje}")
print(f"{len(resultados)} pruebas aprobadas · lote {ID_LOTE}")

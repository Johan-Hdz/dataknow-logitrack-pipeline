# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — modelo dimensional, reglas de negocio y KPIs (pasos 3.10, 3.11 y 4.2)
# MAGIC
# MAGIC Lee `logitrack_<entorno>.silver` y construye `logitrack_<entorno>.gold`:
# MAGIC
# MAGIC - **Dimensiones:** `dim_fecha`, `dim_zonas` (índice de dificultad, R12), `dim_conductores`
# MAGIC   (antigüedad, vehículo controlado, sin nombres) y `dim_remitentes` (segmento y SLA).
# MAGIC - **Hechos:** `fact_envios` (R2 a R6), `fact_rutas` (R11), `fact_desempeno_conductor` (R7),
# MAGIC   `fact_trazabilidad_envio` (R10) y `fact_alertas_zona` (R8).
# MAGIC - **Agregaciones:** `agg_entregas_zona_dia`, `agg_entregas_remitente_mes`,
# MAGIC   `agg_patrones_fallo_zona`, `agg_retrasos_zona_hora` (R13) y `agg_atribucion_fallos` (R9).
# MAGIC - **KPIs:** `kpi_ejecutivos` por mes.
# MAGIC
# MAGIC Idempotente: cada tabla se reemplaza completa (`CREATE OR REPLACE`). Optimización: hechos
# MAGIC grandes particionados por mes con Z-ORDER; el resto con clustering líquido.
# MAGIC
# MAGIC **Una tarea por tabla:** las dependencias se leen de la propia consulta (qué tablas de Gold
# MAGIC usa). Si una falla, se registra en `err_pipeline`, se omiten solo las que dependen de ella y
# MAGIC el notebook termina en error al final.

# COMMAND ----------

# MAGIC %run ../operacion/utilidades

# COMMAND ----------

# Mismo criterio que Silver: marcas de tiempo de negocio en TIMESTAMP_NTZ (hora de Bogotá)
HOY = "to_date(from_utc_timestamp(current_timestamp(), 'America/Bogota'))"

# Parámetros de negocio (Sprint 1, reglas R7 a R9)
PESOS = {"tasa_exito": 0.35, "adherencia": 0.20, "velocidad": 0.20, "intentos": 0.15, "calif": 0.10}
UMBRAL_ALERTA = 1.25  # R8: tasa del día > 125 % del promedio de las 4 semanas previas
MIN_CERRADOS_ALERTA = 10  # R8: mínimo de envíos cerrados para evaluar una zona en un día
UMBRAL_ATRIBUIBLE_PP = 15  # R9: puntos porcentuales sobre los pares de la zona
MIN_ENVIOS_ATRIBUIBLE = 30  # R9
BENCHMARK_FALLO_PCT = 8.0  # benchmark del sector (enunciado)

tablas_creadas: list[tuple] = []
tareas = Ejecutor("gold")


def crear(
    nombre: str,
    consulta: str,
    comentario: str,
    particion=None,
    cluster=None,
    zorder=None,
    antes=None,
    depende=(),
):
    """CREATE OR REPLACE con particionamiento o clustering líquido; Z-ORDER opcional.
    `antes` prepara vistas que usa la consulta; `depende` agrega dependencias que no aparecen en
    ella de forma directa."""

    def tarea() -> None:
        if antes:
            antes()
        opciones = f"PARTITIONED BY ({particion})" if particion else ""
        if cluster:
            opciones = f"CLUSTER BY ({cluster})"
        spark.sql(f"""
            CREATE OR REPLACE TABLE {G}.{nombre} {opciones}
            COMMENT '{comentario}'
            AS {consulta}
        """)
        if zorder:
            spark.sql(f"OPTIMIZE {G}.{nombre} ZORDER BY ({zorder})")
        filas = spark.table(f"{G}.{nombre}").count()
        tablas_creadas.append((nombre, filas, particion or cluster or "-", comentario))
        print(f"{nombre}: {filas:,} filas")

    # Tablas de Gold que lee la consulta: catalogo.gold.<tabla>
    leidas = set(re.findall(rf"{re.escape(G)}\.(\w+)", consulta)) - {nombre}
    tareas.ejecutar(nombre, tarea, sorted(leidas | set(depende)))


# COMMAND ----------

# MAGIC %md ## Dimensiones

# COMMAND ----------

crear(
    "dim_fecha",
    f"""
    SELECT fecha,
           year(fecha) AS anio, quarter(fecha) AS trimestre, month(fecha) AS mes,
           date_format(fecha, 'yyyy-MM') AS anio_mes, day(fecha) AS dia,
           dayofweek(fecha) AS dia_semana_num,
           element_at(array('Domingo','Lunes','Martes','Miércoles','Jueves','Viernes','Sábado'),
                      dayofweek(fecha)) AS dia_semana,
           dayofweek(fecha) IN (1, 7) AS es_fin_de_semana,
           month(fecha) IN (11, 12) AS es_temporada_pico
    FROM (
        SELECT explode(sequence(desde, hasta, INTERVAL 1 DAY)) AS fecha
        FROM (SELECT min(fec_recepcion) AS desde, greatest(max(fec_recepcion), {HOY}) AS hasta
              FROM {S}.tms_envios)
    )
    """,
    "Calendario del periodo con temporada pico (noviembre y diciembre)",
    cluster="fecha",
)

# R12: índice de dificultad = redondeo de 0,5 × tráfico (1-5) + 0,5 × quintil de distancia (1-5)
crear(
    "dim_zonas",
    f"""
    SELECT id_zona, nom_zona, id_ciudad, nombre_ciudad AS municipio, departamento,
           barrio_referencia, latitud_centroide, longitud_centroide, tip_zona,
           nivel_trafico_prom, distancia_bodega_km, quintil_distancia,
           CAST(least(5, greatest(1, round(0.5 * nivel_trafico_prom + 0.5 * quintil_distancia)))
                AS INT) AS indice_dificultad
    FROM (
        SELECT *, ntile(5) OVER (ORDER BY distancia_bodega_km) AS quintil_distancia
        FROM {S}.geo_zonas
    )
    """,
    "Zonas con municipio e índice de dificultad operativa 1 a 5 (R12)",
    cluster="id_zona",
)

# Sin nombres: el Analista solo ve identificadores seudonimizados (Ley 1581 de 2012)
crear(
    "dim_conductores",
    f"""
    SELECT c.cond_id, c.tip_doc, c.num_doc_hmac, c.fec_ingreso,
           CAST(floor(months_between({HOY}, c.fec_ingreso) / 12) AS INT) AS antiguedad_anios,
           c.id_ciudad_base, ci.nombre_ciudad AS ciudad_base,
           c.tip_vehiculo AS tip_vehiculo_fuente, c.vehiculo, c.cod_zona_asignada, c.activo,
           c.calific_promedio_acum, c.ind_calific_nula
    FROM {S}.ope_conductores c
    LEFT JOIN (SELECT DISTINCT id_ciudad, nombre_ciudad FROM {S}.geo_zonas) ci
           ON c.id_ciudad_base = ci.id_ciudad
    """,
    "Conductores con antigüedad y vehículo en catálogo controlado; sin nombres",
    cluster="cond_id",
)

crear(
    "dim_remitentes",
    f"""
    SELECT id_remitente, razon_social, tipo_cliente AS tipo_cliente_fuente, segmento,
           ciudad_principal, sla_entrega_horas, penalidad_porc, activo, ind_sla_texto
    FROM {S}.cli_remitentes
    """,
    "Remitentes con segmento de industria y SLA numérico en horas",
    cluster="id_remitente",
)

# COMMAND ----------

# MAGIC %md ## fact_envios (R2 a R6)

# COMMAND ----------

crear(
    "fact_envios",
    f"""
    WITH e AS (
        SELECT t.*, r.sla_entrega_horas, r.penalidad_porc,
               timestampdiff(SECOND, t.ts_recepcion, t.fec_entrega_real) / 3600.0 AS h_entrega,
               timestampdiff(SECOND, t.fec_entrega_programada, t.fec_entrega_real) / 3600.0
                   AS h_retraso
        FROM {S}.tms_envios t
        JOIN {S}.cli_remitentes r USING (id_remitente)
    ),
    c AS (
        SELECT *,
               estado_final = 'Entregado' AS ind_entregado,
               estado_final <> 'En tránsito' AS ind_cerrado,
               coalesce(estado_final = 'Entregado' AND h_entrega <= sla_entrega_horas, false)
                   AS cumplimiento_sla
        FROM e
    )
    SELECT id_envio, id_remitente, cond_id, id_zona_destino, tip_paquete, peso_kg, ind_peso_nulo,
           fec_recepcion, ts_recepcion, fec_entrega_programada,
           ts_intento1, resultado_intento1, ts_intento2, resultado_intento2, fec_entrega_real,
           estado_final, motivo_fallo_cod, motivo_fallo_desc, num_intentos, vr_declarado,
           sla_entrega_horas, penalidad_porc, ind_entregado, ind_cerrado,
           CASE WHEN ind_entregado THEN round(h_entrega, 2) END AS tiempo_entrega_real_horas,
           cumplimiento_sla,
           CASE WHEN ind_cerrado AND NOT cumplimiento_sla
                THEN round(vr_declarado * penalidad_porc / 100, 2) ELSE 0 END AS costo_penalizacion,
           CASE WHEN ind_entregado THEN round(h_retraso, 2) END AS retraso_horas,
           CASE WHEN NOT ind_entregado THEN 'No entregado'
                WHEN h_retraso <= 0 THEN 'A tiempo'
                WHEN h_retraso <= 4 THEN 'Retraso leve'
                WHEN h_retraso <= 24 THEN 'Retraso moderado'
                ELSE 'Retraso crítico' END AS clasificacion_retraso,
           CAST(ts_intento1 AS DATE) AS fecha_operacion,
           hour(ts_intento1) AS hora_primer_intento,
           date_format(fec_recepcion, 'yyyy-MM') AS anio_mes
    FROM c
    """,
    "Envíos con tiempo de entrega, SLA, penalización, retraso e intentos (R2 a R6)",
    particion="anio_mes",
    zorder="id_zona_destino, cond_id",
)

# COMMAND ----------

# MAGIC %md ## fact_rutas (R11) y fact_desempeno_conductor (R7)

# COMMAND ----------

# La zona de la ruta es la zona destino más frecuente de los envíos del conductor ese día
# (en un empate, la de menor id: sin desempate, dos ejecuciones podían dar zonas distintas)
crear(
    "fact_rutas",
    f"""
    WITH zona_dia AS (
        SELECT cond_id, fecha_operacion,
               max_by(id_zona_destino, struct(n, -id_zona_destino)) AS zona_ruta
        FROM (SELECT cond_id, fecha_operacion, id_zona_destino, count(*) AS n
              FROM {G}.fact_envios WHERE fecha_operacion IS NOT NULL
              GROUP BY cond_id, fecha_operacion, id_zona_destino)
        GROUP BY cond_id, fecha_operacion
    ),
    r AS (
        SELECT g.*, timestampdiff(SECOND, g.ts_inicio, g.ts_fin) / 3600.0 AS horas
        FROM {S}.gps_rutas g
    )
    SELECT r.id_ruta, r.cond_id, r.fec_ruta, r.ts_inicio, r.ts_fin,
           round(r.horas, 2) AS horas_trabajadas, r.km_recorridos,
           r.num_paradas_plan, r.num_paradas_real, r.desviacion_ruta_km,
           r.consumo_combustible, r.ind_consumo_nulo,
           round(try_divide(r.num_paradas_real, r.num_paradas_plan), 4) AS eficiencia_ruta,
           round(try_divide(r.km_recorridos, r.horas), 2) AS velocidad_promedio_kmh,
           round(try_divide(r.desviacion_ruta_km, r.km_recorridos) * 100, 2) AS desviacion_porc,
           z.zona_ruta, c.vehiculo, date_format(r.fec_ruta, 'yyyy-MM') AS anio_mes
    FROM r
    LEFT JOIN zona_dia z ON r.cond_id = z.cond_id AND r.fec_ruta = z.fecha_operacion
    LEFT JOIN {G}.dim_conductores c ON r.cond_id = c.cond_id
    """,
    "Rutas con eficiencia, velocidad promedio y desviación (R11)",
    cluster="fec_ruta, cond_id",
)

p = PESOS
crear(
    "fact_desempeno_conductor",
    f"""
    WITH env AS (
        SELECT cond_id, fecha_operacion, count(*) AS envios_operados,
               sum(CAST(ind_entregado AS INT)) AS entregados,
               avg(CASE WHEN ind_entregado THEN num_intentos END) AS prom_intentos_entregados
        FROM {G}.fact_envios WHERE fecha_operacion IS NOT NULL
        GROUP BY cond_id, fecha_operacion
    ),
    estandar AS (
        SELECT zona_ruta, vehiculo, percentile_approx(velocidad_promedio_kmh, 0.5) AS vel_estandar
        FROM {G}.fact_rutas WHERE zona_ruta IS NOT NULL
        GROUP BY zona_ruta, vehiculo
    ),
    cal AS (
        SELECT e.cond_id, e.fecha_operacion, sum(c.puntaje_1_5) AS suma_puntaje,
               count(c.puntaje_1_5) AS n_puntaje
        FROM {S}.cal_destinatarios c JOIN {G}.fact_envios e USING (id_envio)
        WHERE e.fecha_operacion IS NOT NULL
        GROUP BY e.cond_id, e.fecha_operacion
    ),
    base AS (
        SELECT env.*, r.id_ruta, r.desviacion_porc, r.velocidad_promedio_kmh, est.vel_estandar,
               coalesce(cal.suma_puntaje, 0) AS suma_puntaje,
               coalesce(cal.n_puntaje, 0) AS n_puntaje
        FROM env
        LEFT JOIN {G}.fact_rutas r
               ON env.cond_id = r.cond_id AND env.fecha_operacion = r.fec_ruta
        LEFT JOIN estandar est ON r.zona_ruta = est.zona_ruta AND r.vehiculo = est.vehiculo
        LEFT JOIN cal ON env.cond_id = cal.cond_id AND env.fecha_operacion = cal.fecha_operacion
    ),
    previa AS (
        SELECT *,
               sum(suma_puntaje) OVER w30 AS suma_30d, sum(n_puntaje) OVER w30 AS n_30d
        FROM base
        WINDOW w30 AS (PARTITION BY cond_id ORDER BY datediff(fecha_operacion, DATE'1970-01-01')
                       RANGE BETWEEN 30 PRECEDING AND 1 PRECEDING)
    ),
    comp AS (
        SELECT *,
               try_divide(entregados, envios_operados) AS c_tasa_exito,
               1 - least(desviacion_porc / 100, 1) AS c_adherencia,
               least(try_divide(velocidad_promedio_kmh, vel_estandar), 1) AS c_velocidad,
               (try_divide(1, prom_intentos_entregados) - 0.5) / 0.5 AS c_intentos,
               CASE WHEN n_puntaje > 0 THEN (suma_puntaje / n_puntaje - 1) / 4
                    WHEN n_30d > 0 THEN (suma_30d / n_30d - 1) / 4 END AS c_calif,
               n_puntaje = 0 AND n_30d > 0 AS ind_calificacion_30d
        FROM previa
    )
    SELECT cond_id, fecha_operacion, envios_operados, entregados, id_ruta,
           round(c_tasa_exito, 4) AS tasa_exito,
           round(c_adherencia, 4) AS adherencia_ruta_normalizada,
           round(c_velocidad, 4) AS velocidad_vs_estandar_zona,
           round(c_intentos, 4) AS inversa_intentos_promedio,
           round(c_calif, 4) AS calificacion_destinatario_normalizada,
           round(
             ({p["tasa_exito"]} * c_tasa_exito + {p["adherencia"]} * coalesce(c_adherencia, 0)
              + {p["velocidad"]} * coalesce(c_velocidad, 0)
              + {p["intentos"]} * coalesce(c_intentos, 0)
              + {p["calif"]} * coalesce(c_calif, 0))
             / ({p["tasa_exito"]} + {p["adherencia"]} * CAST(c_adherencia IS NOT NULL AS INT)
                + {p["velocidad"]} * CAST(c_velocidad IS NOT NULL AS INT)
                + {p["intentos"]} * CAST(c_intentos IS NOT NULL AS INT)
                + {p["calif"]} * CAST(c_calif IS NOT NULL AS INT)), 2) AS score_desempeno,
           c_calif IS NULL AS ind_calificacion_reponderada,
           ind_calificacion_30d,
           (c_adherencia IS NULL OR c_velocidad IS NULL OR c_intentos IS NULL OR c_calif IS NULL)
               AS ind_score_reponderado,
           date_format(fecha_operacion, 'yyyy-MM') AS anio_mes
    FROM comp
    """,
    "Score de desempeño diario por conductor con 5 componentes ponderados (R7)",
    cluster="fecha_operacion, cond_id",
)

# COMMAND ----------

# MAGIC %md ## fact_trazabilidad_envio (R10) y fact_alertas_zona (R8)

# COMMAND ----------


def preparar_eventos() -> None:
    """Vista con todos los eventos; los inválidos van a la tabla de errores (R10)."""
    spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW eventos AS
    WITH dev AS (
        SELECT id_envio, max(fec_novedad) AS ts_dev
        FROM {S}.dir_novedades WHERE es_devolucion GROUP BY id_envio
    ),
    ev AS (
        SELECT id_envio, 'RECEPCION' AS tipo_evento, 1 AS orden, ts_recepcion AS ts_evento,
               CAST(NULL AS STRING) AS detalle FROM {G}.fact_envios
        UNION ALL
        SELECT id_envio, 'INTENTO_FALLIDO', 2, ts_intento1, motivo_fallo_desc
        FROM {G}.fact_envios WHERE resultado_intento1 = 'Fallido'
        UNION ALL
        SELECT id_envio, 'INTENTO_FALLIDO', 2, ts_intento2, motivo_fallo_desc
        FROM {G}.fact_envios WHERE resultado_intento2 = 'Fallido'
        UNION ALL
        SELECT n.id_envio, 'NOVEDAD', 3, n.fec_novedad, n.tip_novedad_desc
        FROM {S}.dir_novedades n
        UNION ALL
        SELECT id_envio, 'ENTREGA', 4, fec_entrega_real, CAST(NULL AS STRING)
        FROM {G}.fact_envios WHERE ind_entregado
        UNION ALL
        SELECT f.id_envio, 'DEVOLUCION_REMITENTE', 5,
               coalesce(dev.ts_dev, greatest(f.ts_intento1, f.ts_intento2)), CAST(NULL AS STRING)
        FROM {G}.fact_envios f LEFT JOIN dev USING (id_envio)
        WHERE f.estado_final = 'Devuelto al remitente'
    )
    SELECT ev.*, f.ts_recepcion, f.anio_mes
    FROM ev JOIN {G}.fact_envios f USING (id_envio)
    """)

    # R10: un evento sin marca de tiempo o anterior a la recepción va a la tabla de errores
    invalidos = spark.sql("""
        SELECT * FROM eventos
        WHERE tipo_evento <> 'RECEPCION' AND (ts_evento IS NULL OR ts_evento < ts_recepcion)
    """)
    n_invalidos = invalidos.count()
    if n_invalidos:
        invalidos.createOrReplaceTempView("eventos_invalidos")
        spark.sql(f"""
            DELETE FROM {CATALOGO}.operaciones.err_pipeline
            WHERE capa = 'gold' AND id_lote = '{ID_LOTE}'
        """)
        spark.sql(f"""
            INSERT INTO {CATALOGO}.operaciones.err_pipeline
            SELECT '{ID_LOTE}', 'gold', 'fact_trazabilidad_envio',
                   concat_ws('|', CAST(id_envio AS STRING), tipo_evento), 'R10',
                   'Evento sin marca de tiempo o anterior a la recepción',
                   to_json(struct(id_envio, tipo_evento, ts_evento, ts_recepcion, detalle)),
                   current_timestamp()
            FROM eventos_invalidos
        """)
    print(f"Eventos inválidos enviados a errores: {n_invalidos:,}")


crear(
    "fact_trazabilidad_envio",
    """
    SELECT id_envio,
           row_number() OVER (PARTITION BY id_envio ORDER BY ts_evento, orden) AS secuencia,
           tipo_evento, ts_evento, detalle,
           round(timestampdiff(SECOND,
                 lag(ts_evento) OVER (PARTITION BY id_envio ORDER BY ts_evento, orden),
                 ts_evento) / 60.0, 1) AS minutos_desde_evento_anterior,
           anio_mes
    FROM eventos
    WHERE tipo_evento = 'RECEPCION' OR (ts_evento IS NOT NULL AND ts_evento >= ts_recepcion)
    """,
    "Línea de tiempo de cada envío, un registro por evento en orden cronológico (R10)",
    particion="anio_mes",
    zorder="id_envio",
    antes=preparar_eventos,
    depende=("fact_envios",),
)

# R8: tasa de fallo del día vs. las mismas fechas de semana de las 4 semanas previas
crear(
    "fact_alertas_zona",
    f"""
    WITH d AS (
        SELECT id_zona_destino AS id_zona, fecha_operacion AS fecha,
               sum(CAST(ind_cerrado AS INT)) AS cerrados,
               sum(CAST(ind_cerrado AND NOT ind_entregado AS INT)) AS fallos
        FROM {G}.fact_envios WHERE fecha_operacion IS NOT NULL
        GROUP BY id_zona_destino, fecha_operacion
    ),
    h AS (
        SELECT *, sum(fallos) OVER w AS fallos_hist, sum(cerrados) OVER w AS cerrados_hist
        FROM d
        WINDOW w AS (PARTITION BY id_zona, dayofweek(fecha)
                     ORDER BY datediff(fecha, DATE'1970-01-01')
                     RANGE BETWEEN 28 PRECEDING AND 1 PRECEDING)
    ),
    t AS (
        SELECT *, try_divide(fallos, cerrados) AS tasa_actual,
               try_divide(fallos_hist, cerrados_hist) AS promedio_historico
        FROM h
    )
    SELECT t.id_zona, z.municipio, t.fecha, dayofweek(t.fecha) AS dia_semana_num,
           t.cerrados, t.fallos,
           round(t.tasa_actual, 4) AS tasa_actual,
           round(t.promedio_historico, 4) AS promedio_historico,
           round((try_divide(t.tasa_actual, t.promedio_historico) - 1) * 100, 2) AS pct_desviacion
    FROM t JOIN {G}.dim_zonas z USING (id_zona)
    WHERE t.cerrados >= {MIN_CERRADOS_ALERTA} AND t.promedio_historico > 0
      AND t.tasa_actual > {UMBRAL_ALERTA} * t.promedio_historico
    """,
    "Alertas de zona: tasa de fallo diaria > 125 % del promedio de 4 semanas (R8)",
    cluster="fecha, id_zona",
)

# COMMAND ----------

# MAGIC %md ## Agregaciones y KPIs

# COMMAND ----------

# Necesidad 1: tasa de entrega exitosa y costo de penalizaciones, diario por zona
crear(
    "agg_entregas_zona_dia",
    f"""
    SELECT f.fec_recepcion AS fecha, f.id_zona_destino AS id_zona, z.municipio,
           z.indice_dificultad,
           count(*) AS envios, sum(CAST(ind_cerrado AS INT)) AS cerrados,
           sum(CAST(ind_entregado AS INT)) AS entregados,
           round(try_divide(sum(CAST(ind_entregado AS INT)),
                            sum(CAST(ind_cerrado AS INT))) * 100, 2) AS tasa_entrega_exitosa_pct,
           round(avg(CAST(cumplimiento_sla AS INT)) * 100, 2) AS cumplimiento_sla_pct,
           round(sum(costo_penalizacion), 2) AS costo_penalizacion_cop,
           round(avg(tiempo_entrega_real_horas), 2) AS tiempo_entrega_prom_h
    FROM {G}.fact_envios f JOIN {G}.dim_zonas z ON f.id_zona_destino = z.id_zona
    GROUP BY f.fec_recepcion, f.id_zona_destino, z.municipio, z.indice_dificultad
    """,
    "Entregas diarias por zona: tasa de éxito, SLA y costo de penalizaciones",
    cluster="fecha, id_zona",
)

# Necesidad 1: por remitente (cliente) y tipo de paquete, mensual
crear(
    "agg_entregas_remitente_mes",
    f"""
    SELECT f.anio_mes, f.id_remitente, r.razon_social, r.segmento, f.tip_paquete,
           count(*) AS envios, sum(CAST(ind_entregado AS INT)) AS entregados,
           round(try_divide(sum(CAST(ind_entregado AS INT)),
                            sum(CAST(ind_cerrado AS INT))) * 100, 2) AS tasa_entrega_exitosa_pct,
           round(avg(CAST(cumplimiento_sla AS INT)) * 100, 2) AS cumplimiento_sla_pct,
           round(sum(costo_penalizacion), 2) AS costo_penalizacion_cop
    FROM {G}.fact_envios f JOIN {G}.dim_remitentes r USING (id_remitente)
    GROUP BY f.anio_mes, f.id_remitente, r.razon_social, r.segmento, f.tip_paquete
    """,
    "Entregas mensuales por remitente y tipo de paquete con costo de penalizaciones",
    cluster="anio_mes, id_remitente",
)

# Necesidad 3: causa declarada × franja horaria del intento × zona
crear(
    "agg_patrones_fallo_zona",
    f"""
    WITH f AS (
        SELECT id_zona_destino AS id_zona, motivo_fallo_desc,
               CASE WHEN hora_primer_intento < 12 THEN 'Mañana (08-12)'
                    WHEN hora_primer_intento < 16 THEN 'Tarde (12-16)'
                    ELSE 'Final del día (16-20)' END AS franja_horaria
        FROM {G}.fact_envios
        WHERE resultado_intento1 = 'Fallido' AND motivo_fallo_desc IS NOT NULL
    )
    SELECT f.id_zona, z.municipio, z.indice_dificultad, f.motivo_fallo_desc, f.franja_horaria,
           count(*) AS intentos_fallidos,
           round(count(*) * 100.0 / sum(count(*)) OVER (PARTITION BY f.id_zona), 2) AS pct_en_zona
    FROM f JOIN {G}.dim_zonas z USING (id_zona)
    GROUP BY f.id_zona, z.municipio, z.indice_dificultad, f.motivo_fallo_desc, f.franja_horaria
    """,
    "Primer intento fallido por zona, causa declarada y franja horaria",
    cluster="id_zona",
)

# Necesidad 4 y R13: retrasos por zona, hora del intento y día de la semana
crear(
    "agg_retrasos_zona_hora",
    f"""
    SELECT f.id_zona_destino AS id_zona, z.municipio, z.nivel_trafico_prom,
           dayofweek(f.fecha_operacion) AS dia_semana_num, f.hora_primer_intento,
           count(*) AS envios, sum(CAST(ind_entregado AS INT)) AS entregados,
           round(avg(f.retraso_horas), 2) AS retraso_prom_h,
           round(avg(CAST(f.retraso_horas > 0 AS INT)) * 100, 2) AS pct_con_retraso,
           round(avg(CAST(f.clasificacion_retraso = 'Retraso crítico' AS INT)) * 100, 2)
               AS pct_retraso_critico
    FROM {G}.fact_envios f JOIN {G}.dim_zonas z ON f.id_zona_destino = z.id_zona
    WHERE f.fecha_operacion IS NOT NULL
    GROUP BY f.id_zona_destino, z.municipio, z.nivel_trafico_prom,
             dayofweek(f.fecha_operacion), f.hora_primer_intento
    """,
    "Retrasos por zona, día de la semana y hora del primer intento (R13)",
    cluster="id_zona",
)

# Necesidad 3 y R9: fallo atribuible al conductor vs. estructural de la zona (últimos 30 días)
crear(
    "agg_atribucion_fallos",
    f"""
    WITH lim AS (SELECT max(fecha_operacion) AS fmax FROM {G}.fact_envios),
    b AS (
        SELECT f.cond_id, f.id_zona_destino AS id_zona, count(*) AS cerrados,
               sum(CAST(NOT f.ind_entregado AS INT)) AS fallos
        FROM {G}.fact_envios f, lim
        WHERE f.ind_cerrado AND f.fecha_operacion > date_sub(lim.fmax, 30)
        GROUP BY f.cond_id, f.id_zona_destino
    ),
    z AS (SELECT id_zona, sum(cerrados) AS zc, sum(fallos) AS zf FROM b GROUP BY id_zona),
    g AS (SELECT try_divide(sum(fallos), sum(cerrados)) AS tasa_global FROM b),
    t AS (
        SELECT b.*, try_divide(b.fallos, b.cerrados) AS tasa_conductor,
               try_divide(z.zf - b.fallos, z.zc - b.cerrados) AS tasa_pares,
               try_divide(z.zf, z.zc) AS tasa_zona, g.tasa_global
        FROM b JOIN z USING (id_zona) CROSS JOIN g
    )
    SELECT (SELECT date_sub(fmax, 29) FROM lim) AS ventana_desde,
           (SELECT fmax FROM lim) AS ventana_hasta,
           cond_id, id_zona, cerrados, fallos,
           round(tasa_conductor, 4) AS tasa_conductor, round(tasa_pares, 4) AS tasa_pares,
           round((tasa_conductor - tasa_pares) * 100, 2) AS diferencia_pp,
           round(tasa_zona, 4) AS tasa_zona,
           cerrados >= {MIN_ENVIOS_ATRIBUIBLE}
               AND (tasa_conductor - tasa_pares) * 100 > {UMBRAL_ATRIBUIBLE_PP}
               AS ind_fallo_atribuible_conductor,
           CASE WHEN cerrados >= {MIN_ENVIOS_ATRIBUIBLE}
                     AND (tasa_conductor - tasa_pares) * 100 > {UMBRAL_ATRIBUIBLE_PP}
                     THEN 'Atribuible al conductor'
                WHEN tasa_zona > tasa_global THEN 'Estructural de la zona'
                ELSE 'Sin desviación' END AS clasificacion_fallo
    FROM t
    """,
    "Fallos por conductor y zona en 30 días: atribuibles al conductor o estructurales (R9)",
    cluster="id_zona, cond_id",
)

# KPIs ejecutivos por mes
crear(
    "kpi_ejecutivos",
    f"""
    WITH e AS (
        SELECT anio_mes, count(*) AS envios, sum(CAST(ind_cerrado AS INT)) AS cerrados,
               sum(CAST(ind_entregado AS INT)) AS entregados,
               avg(CASE WHEN ind_cerrado THEN CAST(cumplimiento_sla AS INT) END) AS sla,
               sum(costo_penalizacion) AS costo,
               avg(tiempo_entrega_real_horas) AS t_entrega,
               avg(CASE WHEN ind_entregado
                        THEN CAST(clasificacion_retraso = 'A tiempo' AS INT) END) AS a_tiempo,
               avg(CASE WHEN resultado_intento1 = 'Fallido'
                        THEN CAST(motivo_fallo_desc = 'Destinatario ausente' AS INT) END)
                   AS dest_ausente
        FROM {G}.fact_envios GROUP BY anio_mes
    ),
    d AS (SELECT anio_mes, avg(score_desempeno) AS score FROM {G}.fact_desempeno_conductor
          GROUP BY anio_mes),
    a AS (SELECT date_format(fecha, 'yyyy-MM') AS anio_mes, count(*) AS alertas
          FROM {G}.fact_alertas_zona GROUP BY date_format(fecha, 'yyyy-MM'))
    SELECT e.anio_mes, e.envios, e.cerrados, e.entregados,
           round(try_divide(e.entregados, e.cerrados) * 100, 2) AS tasa_entrega_exitosa_pct,
           round((1 - try_divide(e.entregados, e.cerrados)) * 100, 2) AS tasa_entrega_fallida_pct,
           {BENCHMARK_FALLO_PCT} AS benchmark_fallida_pct,
           round(e.sla * 100, 2) AS cumplimiento_sla_pct,
           round(e.costo, 0) AS costo_penalizaciones_cop,
           round(e.t_entrega, 2) AS tiempo_entrega_prom_h,
           round(e.a_tiempo * 100, 2) AS entregas_a_tiempo_pct,
           round(e.dest_ausente * 100, 2) AS fallos_destinatario_ausente_pct,
           round(d.score, 2) AS score_desempeno_prom,
           coalesce(a.alertas, 0) AS alertas_zona
    FROM e LEFT JOIN d USING (anio_mes) LEFT JOIN a USING (anio_mes)
    """,
    "KPIs ejecutivos mensuales: éxito, fallo vs. benchmark del 8 %, SLA, costo y desempeño",
    cluster="anio_mes",
)

# COMMAND ----------

print(f"Gold terminado en {(datetime.now(UTC) - INICIO).seconds} s · lote {ID_LOTE}")
if tablas_creadas:
    display(
        spark.createDataFrame(
            tablas_creadas, "tabla string, filas long, optimizacion string, descripcion string"
        )
    )

# COMMAND ----------

tareas.cerrar(
    "gold_transformar", filas=sum(t[1] for t in tablas_creadas), tablas=len(tablas_creadas)
)

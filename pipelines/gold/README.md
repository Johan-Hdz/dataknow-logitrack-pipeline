# Gold — modelo dimensional, reglas de negocio y KPIs

Notebook `gold_transformar.py`, desplegado en `/Shared/dataknow/gold/gold_transformar`. Lee `logitrack_<entorno>.silver` y reemplaza completas las tablas de `logitrack_<entorno>.gold` (idempotente). Parámetros: `entorno` e `id_lote`.

## Tablas

| Tabla | Grano | Reglas | Optimización |
| --- | --- | --- | --- |
| `dim_fecha` | Día | Temporada pico nov–dic | Clustering por `fecha` |
| `dim_zonas` | Zona | R12: `indice_dificultad` 1 a 5; municipio y departamento | Clustering por `id_zona` |
| `dim_conductores` | Conductor | Antigüedad en años, vehículo controlado (Moto, Bicicleta, Van, Camion); **sin nombres** | Clustering por `cond_id` |
| `dim_remitentes` | Remitente | Segmento de industria y SLA numérico en horas | Clustering por `id_remitente` |
| `fact_envios` | Envío | R2 SLA y penalización, R3 tiempo de entrega, R4 clasificación de retraso, R5 intentos, R6 motivo legible | Partición por `anio_mes` + Z-ORDER (`id_zona_destino`, `cond_id`) |
| `fact_rutas` | Ruta (conductor × día) | R11: eficiencia, velocidad promedio y desviación; zona de la ruta | Clustering por (`fec_ruta`, `cond_id`) |
| `fact_desempeno_conductor` | Conductor × fecha de operación | R7: score con 5 componentes normalizados a 0–1 | Clustering por (`fecha_operacion`, `cond_id`) |
| `fact_trazabilidad_envio` | Evento de un envío | R10: recepción, intentos fallidos, novedades, entrega y devolución en orden, con minutos desde el evento anterior | Partición por `anio_mes` + Z-ORDER (`id_envio`) para la consulta de servicio al cliente |
| `fact_alertas_zona` | Zona × día con alerta | R8: tasa del día > 125 % del promedio de las 4 semanas previas (mismo día de la semana) | Clustering por (`fecha`, `id_zona`) |

## Agregaciones (necesidades del negocio)

| Tabla | Responde a | Contenido |
| --- | --- | --- |
| `agg_entregas_zona_dia` | Tasa de éxito y costo de penalizaciones con actualización diaria | Por día y zona: envíos, cerrados, entregados, tasa de éxito, % SLA, costo y tiempo promedio |
| `agg_entregas_remitente_mes` | Tasa de éxito por cliente y tipo de paquete | Por mes, remitente, segmento y tipo de paquete |
| `agg_patrones_fallo_zona` | Patrones de fallo: causa declarada × horario × zona | Primer intento fallido por zona, causa y franja horaria, con % dentro de la zona |
| `agg_retrasos_zona_hora` | Retrasos por tráfico, hora y día de la semana (R13) | Por zona, día de la semana y hora del primer intento: retraso promedio y % con retraso |
| `agg_atribucion_fallos` | Fallo del conductor vs. estructural de la zona (R9) | Últimos 30 días: tasa del conductor vs. sus pares en la zona y clasificación |
| `kpi_ejecutivos` | Tablero ejecutivo | Por mes: tasa de éxito y de fallo frente al benchmark del 8 %, % SLA, costo de penalizaciones, tiempo de entrega, % a tiempo, % "destinatario ausente", score promedio y alertas |

## Decisiones

- **Penalización (R2):** se cobra en los envíos **cerrados** que incumplen el SLA, incluidos los devueltos. Un envío *En tránsito* aún puede cumplir y no se penaliza todavía.
- **Score (R7):** si falta un componente (por ejemplo, sin calificaciones ni historial de 30 días), se excluye y los demás pesos se reponderan a 1,00; `ind_calificacion_reponderada` e `ind_score_reponderado` lo indican. La calificación se asigna a la fecha de operación del envío, no a la fecha de la calificación.
- **Fecha de operación:** la del primer intento; une envíos con la ruta GPS del conductor ese día (S-07).
- **Alertas (R8):** se evalúan solo con al menos 10 envíos cerrados ese día y promedio histórico > 0, para evitar alertas por ruido.
- **R10:** un evento sin marca de tiempo o anterior a la recepción va a `operaciones.err_pipeline` (capa `gold`) y no entra a la trazabilidad.

## Linaje de campos calculados

| Campo (tabla Gold) | Origen (Silver ← Bronze ← fuente) | Transformación | Propósito |
| --- | --- | --- | --- |
| `fact_envios.clasificacion_retraso` | `tms_envios.fec_entrega_real`, `fec_entrega_programada`, `estado_final` ← `TMS_ENVIOS` | `retraso_horas = fec_entrega_real − fec_entrega_programada`; ≤ 0 A tiempo, ≤ 4 leve, ≤ 24 moderado, > 24 crítico; si no se entregó, "No entregado" (R4) | Identificar zonas y horarios con más retrasos frente a lo comprometido |
| `fact_envios.costo_penalizacion` | `tms_envios.vr_declarado`, `ts_recepcion`, `fec_entrega_real` + `cli_remitentes.sla_entrega_horas`, `penalidad_porc` ← `TMS_ENVIOS`, `CLI_REMITENTES` | `cumplimiento_sla = Entregado y tiempo de entrega ≤ SLA`; si el envío cerrado incumple, `vr_declarado × penalidad_porc ÷ 100` (R2, R3) | Cuantificar el costo de las penalizaciones contractuales |
| `fact_desempeno_conductor.score_desempeno` | `fact_envios` (intentos, entregas), `fact_rutas` (desviación, velocidad), `cal_destinatarios.puntaje_1_5` ← `TMS_ENVIOS`, `GPS_RUTAS`, `CAL_DESTINATARIOS` | `0,35 tasa_exito + 0,20 adherencia + 0,20 velocidad vs. mediana de la zona y vehículo + 0,15 inversa de intentos + 0,10 calificación`, cada uno en 0–1, redondeado a 2 decimales (R7) | Calcular bonos de productividad de forma justa |
| `dim_zonas.indice_dificultad` | `geo_zonas.nivel_trafico_prom`, `distancia_bodega_km` ← `GEO_ZONAS` | `round(0,5 × tráfico + 0,5 × quintil de distancia)`, acotado a 1–5 (R12) | Comparar zonas con dificultad operativa similar |
| `fact_alertas_zona.pct_desviacion` | `fact_envios` (cerrados y fallidos por zona y día) ← `TMS_ENVIOS` | `(tasa del día ÷ promedio de las 4 semanas previas − 1) × 100`, solo si la tasa supera el 125 % (R8) | Alertar a operaciones sobre zonas que empeoran |

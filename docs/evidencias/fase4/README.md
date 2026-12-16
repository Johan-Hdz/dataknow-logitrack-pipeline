# Evidencias — Fase 4: orquestación

Pipeline `pl_maestro_logitrack` de Azure Data Factory en el entorno `dev`. Diseño, reintentos y alertas: [`orchestration/README.md`](../../../orchestration/README.md). Las capturas se tomaron en México (UTC−6); los correos muestran la hora en UTC y, en sus campos, la de Bogotá (UTC−5).

## Entregables y dónde están

| Entregable del enunciado | Ubicación | Evidencia |
| --- | --- | --- |
| Definición del DAG | [`orchestration/`](../../../orchestration/) | Capturas 03 y 04 |
| Ejecución exitosa del pipeline completo | Data Factory → Supervisar | Captura 04 |
| Alerta de fallo con pipeline, tarea, hora y error | [`alerta_fallo.kql`](../../../orchestration/monitoreo/alerta_fallo.kql) | Captura 06 |
| Reporte diario de la ejecución | [`resumen_diario.kql`](../../../orchestration/monitoreo/resumen_diario.kql) | Captura 07 |
| Historial con dos o más ejecuciones | Data Factory → Supervisar | Captura 08 |

## 1. Despliegue e identidad

Terraform crea la identidad de Data Factory en Databricks, sus permisos, los jobs, los pipelines, el disparador y las alertas.

![Resultado del apply](01_apply.png)

Los cinco jobs se ejecutan como la identidad administrada de Data Factory, no como la persona que desplegó.

![Jobs con Ejecutar como = Data Factory](02_job_run_as.png)

Permisos de Data Factory en Unity Catalog, otorgados por esquema (aquí, `silver`).

![Permisos sobre el esquema silver](02b_permisos_silver.png)

Silver se reescribió para correr en cómputo serverless: mismas filas y mismos rechazados que en la Fase 3, en 3 min 29 s en lugar de 21 min.

![Silver de la Fase 3 contra la de la Fase 4](02c_silver_fase3_vs_fase4.png)

## 2. DAG

Seis tareas en cadena; cada una inicia solo si la anterior terminó bien.

![Pipeline maestro en Data Factory Studio](03_dag_maestro.png)

## 3. Ejecución exitosa

Las seis tareas terminaron en **Correcto**.

![Ejecución completa](04_ejecucion_exitosa.png)

## 4. Historial de ejecuciones

Cuatro ejecuciones del 2026-12-15: dos completas y dos fallos provocados para probar los reintentos y las alertas.

![Historial del pipeline maestro](08_historial_ejecuciones.png)

| Inicio | Prueba | Resultado | Duración |
| --- | --- | --- | --- |
| 1:05 a. m. | Parámetros por defecto | Correcto | 15 min 53 s |
| 3:00 p. m. | `simular_fallo = GPS_RUTAS` | Error esperado, tras 4 intentos | 22 min 29 s |
| 4:26 p. m. | `tablas = [{"tabla": "TABLA_INEXISTENTE"}]` | Error esperado, 1 intento | 1 min 27 s |
| 4:35 p. m. | Parámetros por defecto | Correcto | 14 min 16 s |

**Idempotencia:** las dos ejecuciones completas, sin cambios en la fuente, dieron los mismos totales: Silver 2 534 113, Gold 7 216 432 y 19 887 rechazados.

## 5. Reintentos con espera exponencial

En la ejecución de las 3:00 p. m. Bronze y la validación de volúmenes terminaron bien y Silver falló, así que Gold no inició.

![Ejecución con fallo simulado en Silver](05_ejecucion_fallida.png)

Intentos de Silver según los registros de Data Factory en Log Analytics (hora de México):

| Intento | Resultado registrado | Espera siguiente |
| --- | --- | --- |
| 1 | 3:10:50 p. m. · 6 de 7 tablas correctas; falla `GPS_RUTAS` | 60 s |
| 2 | 3:13:13 p. m. · solo repite `GPS_RUTAS` | 120 s |
| 3 | 3:16:41 p. m. · solo repite `GPS_RUTAS` | 240 s |
| 4 | 3:22:16 p. m. · se agotan los intentos y se notifica | — |

- **El fallo de una tabla no detiene las independientes:** las otras seis se procesaron en el primer intento.
- **Un error definitivo no se reintenta:** con una tabla inexistente hubo un solo intento. En la Fase 3 ese mismo error tardaba 4 min 57 s; ahora, 1 min 27 s.

## 6. Correos

**Fallo.** Trae pipeline, capa, tarea, fecha y hora, lote y mensaje de error. Es de la ejecución de las 4:26 p. m.; `intentos: 1` confirma que no se gastaron reintentos.

![Correo de fallo](06_correo_fallo.png)

**Resumen diario.** Registros por capa, duración, rechazados y pruebas de calidad. Bronze muestra 0 porque es incremental y la fuente no cambió; Silver y Gold se reconstruyen con todo lo acumulado. El correo incluye además el campo `Alertas_calidad`, que quedó arriba del recorte.

![Correo de resumen diario](07_correo_resumen.png)

**Anomalía de volumen.** El lote trajo 0 filas contra un promedio mayor que 0 en las ejecuciones anteriores. Avisa antes de iniciar Silver y el pipeline continúa.

![Asunto del correo de anomalía de volumen](09_correo_volumen_asunto.png)

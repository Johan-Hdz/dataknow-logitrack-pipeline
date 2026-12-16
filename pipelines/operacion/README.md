# Operación del pipeline

Notebooks de la Fase 4, desplegados en `/Shared/dataknow/operacion/`.

| Archivo | Contenido |
| --- | --- |
| `utilidades.py` | Código común que cargan todos los notebooks con `%run`: parámetros, ejecución de tareas independientes, registro de fallos y estado para Data Factory |
| `validar_volumen.py` | Entre Bronze y Silver: concilia el log con el Parquet y detecta volúmenes que difieren más de 30 % del promedio de las últimas 7 ejecuciones |
| `resumen_ejecucion.py` | Última tarea: registros por capa, duración, rechazados y alertas de calidad del lote |

## Tablas y archivos

| Objeto | Contenido |
| --- | --- |
| `operaciones.control_volumen` | Por lote: filas, promedio previo, desviación, estado (`NORMAL`, `ANOMALIA`, `SIN_HISTORIAL`, `CARGA_INICIAL`) y conciliación |
| `operaciones.ejecuciones_pipeline` | Una fila por ejecución exitosa con las cifras del resumen diario |
| `operaciones/estado_tareas/<id_lote>/<tarea>.json` | Resultado de cada tarea. Data Factory lo lee para reportar el error real: de Databricks solo recibe un mensaje genérico |

Un fallo de tarea queda en `operaciones.err_pipeline` con la regla `FALLO_TAREA`, junto a los registros rechazados. El diseño completo está en [`orchestration/README.md`](../../orchestration/README.md).

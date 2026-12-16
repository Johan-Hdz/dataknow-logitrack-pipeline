# orchestration — DAG diario en Azure Data Factory

`pl_maestro_logitrack` ejecuta el pipeline completo todos los días a las 02:00 `America/Bogota`. Lo despliega Terraform ([`infra/orquestacion.tf`](../infra/orquestacion.tf) y [`infra/monitoreo.tf`](../infra/monitoreo.tf)).

```mermaid
flowchart LR
    T["Disparador<br/>02:00 Bogotá o manual"] --> B["Bronze<br/>7 tablas, incremental"]
    B -->|éxito| V["Validar_Volumen<br/>conciliación y ±30 %"]
    V -->|éxito| S["Silver<br/>limpieza y calidad"]
    S -->|éxito| G["Gold<br/>modelo y KPIs"]
    G -->|éxito| P["Pruebas_Calidad<br/>Q1 a Q9"]
    P -->|éxito| R["Resumen_Diario"]
    R -.-> C1["Correo de resumen"]
    V -.->|"anomalía"| C2["Correo de volumen"]
    B & V & S & G & P -.->|"fallo tras reintentos"| C3["Correo de fallo"]
```

## Contenido

| Archivo | Contenido |
| --- | --- |
| `generar_pipelines.py` | Fuente legible y comentada de los tres pipelines; genera el JSON |
| `pipelines/pl_maestro_logitrack.json` | El DAG: seis tareas en cadena, cada una solo si la anterior terminó bien |
| `pipelines/pl_tarea_bronze.json` | Ejecuta `pl_bronze_ingesta` con reintentos de espera exponencial |
| `pipelines/pl_tarea_databricks.json` | Lo mismo para cualquier job de Databricks; lee el estado que deja el notebook |
| `monitoreo/*.kql` | Consultas de las tres alertas y del tablero |

Después de cambiar el generador: `python orchestration/generar_pipelines.py`. `tests/test_orquestacion.py` falla si el JSON versionado no coincide, si el DAG pierde una dependencia o si la espera deja de ser exponencial.

## Por qué Data Factory

- Es una de las opciones del enunciado para Azure y ya ejecuta la ingesta Bronze: un solo lugar para programar y ver todo.
- Separa orquestación y cómputo: Databricks solo transforma.
- Databricks Workflows obligaría a llamar a Data Factory desde un notebook para Bronze. Airflow en AKS necesita un clúster encendido todo el día.

## Requisitos y cómo se cumplen

| Requisito | Implementación |
| --- | --- |
| Dependencias explícitas | Cada tarea depende de la anterior con la condición `Succeeded` |
| Ejecución diaria a las 02:00 locales | `tr_diario_0200_bogota`, zona horaria `SA Pacific Standard Time` (Bogotá, sin horario de verano) |
| Tres reintentos con backoff exponencial | Ciclo `Until`: 1 intento + 3 reintentos, con esperas de 60, 120 y 240 s |
| Tiempo máximo por tarea | Copia de Bronze, 30 min; Silver, 60; Gold, 30; volúmenes, pruebas y resumen, 15 |
| Alerta de fallo | Correo con DAG, capa, tarea, fecha y hora, mensaje de error y lote |
| Resumen diario | Correo con registros por capa, duración, rechazados, pruebas y alertas de calidad |
| Estado visible sin el código | Libro *LogiTrack - Monitoreo del pipeline* en Azure Monitor, y **Supervisar** en Data Factory |

## Reintentos

La política `retry` de una actividad de Data Factory solo admite un intervalo fijo. `pl_tarea_*` construye la espera creciente:

1. Ejecuta la tarea. Las actividades siguientes usan la condición *Completed*, así que el error queda atrapado en la iteración.
2. Clasifica el resultado: `OK`, `ERROR` (se reintenta) o `ERROR_DEFINITIVO` (no se reintenta).
3. Espera `60 s × 2ⁿ` y repite, hasta terminar bien o agotar los intentos.
4. Si no lo logró, `Fallar_Tarea` deja la ejecución en error con el detalle que lee la alerta.

**Errores definitivos** (repetirlos da el mismo resultado): objeto o columna inexistente y permiso denegado en Azure SQL, prueba de calidad no aprobada, y Bronze que no concilia con su log.

**Reintentar es seguro y barato:** Bronze solo repite la tabla que falló; Silver no repite las tablas que ya terminaron en el mismo lote; Gold reemplaza sus tablas.

## Un fallo no detiene lo independiente

Silver y Gold ejecutan una tarea por tabla. Si una falla:

- el error queda en `operaciones.err_pipeline` con la regla `FALLO_TAREA`;
- se omiten solo las tablas que dependen de ella;
- las demás se procesan;
- el notebook termina en error, se reintenta y, si persiste, no se avanza a la capa siguiente.

## Validación de volúmenes

`validar_volumen` corre entre Bronze y Silver:

- **Conciliación:** las filas del log de Data Factory deben existir en el Parquet. Si no, el pipeline se detiene.
- **Anomalía:** el lote se compara con el promedio de las últimas 7 ejecuciones. Si difiere más de 30 %, llega un correo distinto y el pipeline continúa, porque un pico puede ser real. Con menos de 3 ejecuciones previas no se evalúa, y la carga inicial no cuenta en el promedio.

## Correos

| Regla | Cuándo | Severidad |
| --- | --- | --- |
| `alr-…-fallo` | Una tarea agotó sus reintentos, o el maestro falló o se canceló por otra causa | 1 |
| `alr-…-volumen` | Anomalía de volumen, antes de iniciar Silver | 2 |
| `alr-…-resumen` | El pipeline terminó bien | 4 |

Azure Monitor consulta los registros de Data Factory cada 5 minutos y usa el Action Group de la Fase 2. El correo llega unos minutos después del evento: es el tiempo que tardan los registros en estar disponibles más la frecuencia de evaluación. A cambio, la alerta funciona aunque Databricks esté caído, y no hace falta conectar una cuenta de correo personal (Logic Apps con Outlook).

**Verificar la dirección es obligatorio.** Azure envía un código de verificación a cada correo nuevo del Action Group. Hasta confirmarlo, las alertas se disparan pero no se envía nada, aunque el receptor aparezca como `Enabled`. Si el código venció: portal → Action Group → **Reenviar correos electrónicos de verificación**.

**Alertas de calidad** del resumen = reglas incumplidas por tabla + pruebas no aprobadas + anomalía de volumen.

## Identidad

Data Factory entra a Databricks con su identidad administrada y es dueño de los jobs, así que se ejecutan con sus permisos:

| Objeto | Permiso |
| --- | --- |
| Catálogo `logitrack_<entorno>` | `USE_CATALOG` |
| Esquemas `silver`, `gold` y `operaciones` | `USE_SCHEMA`, `SELECT`, `MODIFY`, `CREATE_TABLE`, `MANAGE` (necesario para reemplazar tablas de otro dueño) |
| Ubicación externa de `bronze` / `operaciones` | `READ_FILES` / `READ_FILES` y `WRITE_FILES` |
| Ámbito de secretos | Lectura |

Cada notebook guarda con qué identidad corrió en el campo `ejecutado_por` de su estado.

## Ejecución manual y pruebas

Data Factory Studio → `pl_maestro_logitrack` → **Agregar desencadenador** → **Desencadenar ahora**:

| Prueba | Parámetro | Qué pasa |
| --- | --- | --- |
| Normal | Ninguno | Las seis tareas en verde y correo de resumen |
| Reintentos y tareas independientes | `simular_fallo` = `GPS_RUTAS` | Silver procesa las otras 6 tablas, reintenta 3 veces y falla; correo de fallo |
| Error definitivo en la fuente | `tablas` = `[{"tabla": "TABLA_INEXISTENTE"}]` | Bronze falla sin reintentar; correo de fallo |

`simular_fallo` acepta también una tabla de Gold (`fact_rutas`) o una prueba (`Q3`).

## Dónde ver el resultado

| Qué | Dónde |
| --- | --- |
| Ejecución y tareas | Data Factory → **Supervisar** → Ejecuciones de canalización |
| Historial | Portal → Monitor → **Libros** → *LogiTrack - Monitoreo del pipeline* |
| Resumen por lote | `operaciones.ejecuciones_pipeline` |
| Control de volumen | `operaciones.control_volumen` |
| Errores | `operaciones.err_pipeline` |

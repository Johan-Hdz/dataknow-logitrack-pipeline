# Evidencias — Fase 3: pipeline Medallion

Pipeline Bronze → Silver → Gold sobre Microsoft Azure (`centralus`), entorno `dev`. Se documenta una capa a la vez; esta página crece con cada paso.

## Entregables y dónde están

| Entregable del enunciado | Ubicación | Evidencia |
| --- | --- | --- |
| Código completo de las tres capas en `/pipelines` | [`pipelines/`](../../../pipelines/) | Bronze, Silver, Gold y pruebas |
| Tabla de errores del pipeline con al menos un registro de prueba | `operaciones/errores_pipeline/` | Bronze: capturas 14 y 15 |
| Reporte de calidad de datos de Silver con métricas de una ejecución | `operaciones.calidad_silver_tablas` y `calidad_silver_columnas` | Capturas 20 y 22 |
| Tres o más tablas o vistas de agregación en Gold, documentadas | `logitrack_dev.gold` y [`pipelines/gold/README.md`](../../../pipelines/gold/README.md) | Captura 23 |
| Resultados de cinco pruebas de calidad con aprobación o fallo | `operaciones.pruebas_calidad` | Captura 24 |

## Bronze

### 1. Fuente lista para la ingesta (paso 3.2)

La identidad administrada de Data Factory existe en `logitrack_source` y solo tiene `db_datareader`: Bronze lee la fuente sin poder modificarla. Script: [`sql/04_verify_source_bronze.sql`](../../../sql/04_verify_source_bronze.sql), ejecutado en el Editor de consultas del portal.

![Identidad de Data Factory en la base](01_fuente_identidad_adf.png)

Las 7 tablas (2 563 000 filas) tienen marca de agua `fec_modificacion` sin valores en el futuro y con índice: la ingesta incremental puede filtrar por ventana sin leer las tablas completas.

![Marcas de agua por tabla](02_fuente_marcas_agua.png)

### 2. Conexiones y datasets de Data Factory (paso 3.3)

Las dos conexiones usan la identidad administrada de Data Factory, sin contraseñas ni llaves. Azure SQL usa la versión 2.0 (recomendada) del conector. La prueba del Data Lake se hace contra el contenedor `bronze`, porque Data Factory solo tiene permisos por contenedor (`bronze` y `operaciones`). Código: [`infra/adf.tf`](../../../infra/adf.tf).

![Servicios vinculados con prueba de conexión correcta](03_adf_servicios_vinculados.png)

Tres datasets parametrizados (carpeta y archivo) sirven para las 7 tablas: consultas a la fuente, Parquet de Bronze y JSON de operación.

![Datasets en Data Factory Studio](04_adf_datasets.png)

### 3. Pipeline Bronze (paso 3.4)

`pl_bronze_ingesta` desplegado con Terraform desde [`pipelines/bronze/pl_bronze_ingesta.json`](../../../pipelines/bronze/pl_bronze_ingesta.json): fija la partición del lote, recorre las 7 tablas en paralelo y registra un resumen al terminar. Diseño: [`pipelines/bronze/README.md`](../../../pipelines/bronze/README.md).

![Pipeline Bronze](05_pipeline_bronze.png)

Por tabla: marca de agua anterior → ventana incremental en Azure SQL → copia a Parquet solo si hay cambios → nueva marca y log. Si la consulta o la copia fallan, el error se registra en `operaciones/errores_pipeline/` y la actividad Fail marca la ejecución como fallida.

![Actividades por tabla dentro del ForEach](06_pipeline_bronze_foreach.png)

### 4. Carga inicial y conciliación (paso 3.5)

Primera ejecución desencadenada manualmente: 5 min 10 s, estado **Correcto**. Al no existir marcas de agua, cada tabla se copió completa desde `1900-01-01T00:00:00`. La vista Gantt muestra las actividades de las 7 tablas, 4 en paralelo, todas en verde.

![Actividades de la ejecución en vista Gantt](07_monitor_ejecucion.png)

La copia más grande, `TMS_ENVIOS`: 2 012 000 filas leídas en Azure SQL y 2 012 000 escritas en el Data Lake, en un solo archivo Parquet (663,9 MB leídos → 110,7 MB escritos con snappy), en 59 s.

![Detalle de la copia de TMS_ENVIOS](08_copia_tms_detalle.png)

El archivo queda en la partición por fecha de ingesta `anio=2026/mes=12/dia=14` y su nombre lleva el inicio de la ventana (`desde_19000101T000000`).

![Archivo Parquet en la partición de Bronze](09_bronze_particiones.png)

Conciliación con [`pipelines/bronze/resumen_ingesta.ps1`](../../../pipelines/bronze/resumen_ingesta.ps1), que lee los logs de `operaciones/logs_ingesta/`: las 7 tablas suman **2 563 000 filas**, igual que la fuente (captura 02), y cada `marca_hasta` coincide con el `MAX(fec_modificacion)` de su tabla. El log registra filas, tamaño y duración por tabla, y el resumen del lote, la duración total. Sin errores.

![Conciliación Bronze contra la fuente](10_conciliacion.png)

### 5. Carga incremental, idempotencia y tabla de errores (paso 3.6)

[`sql/05_simulate_changes.sql`](../../../sql/05_simulate_changes.sql) simula un lote de operación en la fuente, en una transacción y con `fec_modificacion` = hora actual de Bogotá: 300 envíos en tránsito se entregan, llegan 1 000 envíos nuevos y 5 conductores cambian de calificación.

![Cambios simulados en Azure SQL](11_cambios_simulados.png)

**Incremental.** La segunda ejecución copió solo los cambios: 1 300 filas de `TMS_ENVIOS` (ventana desde la marca anterior `2026-12-02T09:54:12`) y 5 de `OPE_CONDUCTORES`; las otras 5 tablas quedaron en `SIN_CAMBIOS` sin escribir Parquet. Las dos marcas avanzaron a `2026-12-14T20:05:38`.

![Segunda ejecución: solo los cambios](12_incremental.png)

**Idempotencia.** La tercera ejecución, sin cambios en la fuente, dejó las 7 tablas en `SIN_CAMBIOS` con 0 filas y las marcas de agua sin moverse: ejecutar el pipeline dos veces no duplica datos.

![Tercera ejecución: sin cambios](13_idempotencia.png)

**Tabla de errores.** Ejecución con el parámetro `tablas = [{"tabla": "TABLA_INEXISTENTE"}]`: `Consultar_Ventana` falla (reintentos incluidos), `Registrar_Error_Fuente` escribe el error y `Fallar_Fuente` deja la ejecución en **Error** para que la alerta de la Fase 4 se dispare.

![Ejecución con error controlado](14_prueba_error.png)

Registro de prueba en `operaciones/errores_pipeline/anio=2026/mes=12/dia=14/`: lote, tabla, actividad, código (`2100`, fallo en el origen) y mensaje de SQL Server. Es el registro de prueba que pide el enunciado para la tabla de errores.

![Registro en la tabla de errores](15_tabla_errores.png)

## Silver

### 6. Unity Catalog (paso 3.7)

Terraform ([`infra/unity_catalog.tf`](../../../infra/unity_catalog.tf)) crea la credencial con el Access Connector, una ubicación externa por contenedor (Bronze de solo lectura), el catálogo `logitrack_dev` y sus esquemas. En las capturas se cubrió el correo del propietario.

![Catálogo logitrack_dev con sus esquemas](16_uc_catalogo.png)

![Ubicaciones externas por contenedor](17_uc_ubicaciones_externas.png)

El notebook [`validar_unity_catalog.py`](../../../pipelines/unity_catalog/validar_unity_catalog.py) pasa 13 comprobaciones: las 4 ubicaciones, la lectura de Bronze conciliada tabla por tabla con los logs de Data Factory (2 013 300 envíos = carga inicial + incremental), la escritura en Bronze bloqueada y una tabla administrada de `silver` guardada en el contenedor `silver`.

![Validación de Unity Catalog](18_uc_validacion.png)

### 7. Capa Silver (pasos 3.8 y 3.9)

Notebook [`silver_transformar.py`](../../../pipelines/silver/silver_transformar.py): las 7 tablas de `logitrack_dev.silver` en Delta, sin duplicados, tipadas, con integridad referencial y sin PII directa. Reglas, estrategia de nulos y tratamiento de PII en [`pipelines/silver/README.md`](../../../pipelines/silver/README.md).

![Tablas de Silver en Unity Catalog](19_silver_tablas.png)

Reporte de calidad por ejecución (`operaciones.calidad_silver_tablas`): filas de Bronze, duplicados exactos, versiones reemplazadas, rechazados, filas en Silver y % de registros conformes.

![Reporte de calidad de Silver](20_silver_calidad.png)

Tabla de errores del pipeline (`operaciones.err_pipeline`): registros rechazados en Silver con su regla y motivo, más el error de prueba de Bronze (`TABLA_INEXISTENTE`).

![Tabla de errores](21_silver_errores.png)

Porcentaje de nulos por columna con su clasificación (crítica, no crítica o estructural) y la estrategia aplicada (`operaciones.calidad_silver_columnas`).

![Nulos por columna y estrategia](22_silver_nulos.png)

## Gold

### 8. Modelo dimensional, agregaciones y KPIs (pasos 3.10 y 3.11)

Notebook [`gold_transformar.py`](../../../pipelines/gold/gold_transformar.py), ejecutado en 65 s con cómputo serverless: 4 dimensiones, 5 hechos con las reglas R2 a R12, 5 agregaciones que responden a las necesidades del negocio y `kpi_ejecutivos`. `fact_envios` (1 987 667 envíos) y `fact_trazabilidad_envio` (4 823 060 eventos) se particionan por mes; el resto usa clustering líquido. Definiciones y linaje de 5 campos calculados en [`pipelines/gold/README.md`](../../../pipelines/gold/README.md).

![Tablas de Gold con filas y optimización](23_gold_tablas.png)

### 9. Pruebas de calidad (paso 3.12)

Notebook [`pruebas_calidad.py`](../../../pipelines/calidad/pruebas_calidad.py): 10 verificaciones (Q1 a Q9, Q6 en dos partes) sobre Silver y Gold, guardadas en `operaciones.pruebas_calidad`. El notebook termina con error si alguna falla; esta ejecución terminó sin error, así que todas quedaron **APROBADAS** (la captura muestra las primeras filas).

En la primera ejecución, Q1 falló: Silver tenía envíos repetidos porque dos catálogos de referencia tenían variantes que solo diferían en mayúsculas y multiplicaban filas en un join. Se corrigió en Silver y se agregó una guarda de llaves únicas; esta captura es posterior a la corrección.

![Resultado de las pruebas de calidad](24_pruebas_calidad.png)

# Evidencias — Fase 3: pipeline Medallion

Pipeline Bronze → Silver → Gold sobre Microsoft Azure (`centralus`), entorno `dev`. Se documenta una capa a la vez; esta página crece con cada paso.

## Entregables y dónde están

| Entregable del enunciado | Ubicación | Evidencia |
| --- | --- | --- |
| Código completo de las tres capas en `/pipelines` | [`pipelines/`](../../../pipelines/) | En construcción |
| Tabla de errores del pipeline con al menos un registro de prueba | Contenedor `operaciones` | Pendiente |
| Reporte de calidad de datos de Silver con métricas de una ejecución | Contenedor `operaciones` | Pendiente |
| Tres o más tablas o vistas de agregación en Gold, documentadas | Contenedor `gold` | Pendiente |
| Resultados de cinco pruebas de calidad con aprobación o fallo | Contenedor `operaciones` | Pendiente |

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

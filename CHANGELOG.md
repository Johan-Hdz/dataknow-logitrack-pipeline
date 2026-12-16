# Changelog

Todos los cambios relevantes del proyecto se registran en este archivo.

El formato sigue [Keep a Changelog](https://keepachangelog.com/es-ES/1.1.0/) y el proyecto usa [Versionado Semántico](https://semver.org/lang/es/). Cada entrada indica fecha, autor y descripción.

## [Unreleased]

## [0.5.0] - 2026-12-15 — Fase 4 completa

Autor: Joahan Hernández Granados

### Added

- 2026-12-15: `orchestration/`: DAG `pl_maestro_logitrack` (Bronze → validación de volúmenes → Silver → Gold → pruebas → resumen) y pipelines `pl_tarea_bronze` y `pl_tarea_databricks` con 3 reintentos y espera exponencial; generados por `generar_pipelines.py`.
- 2026-12-15: `infra/orquestacion.tf`: identidad de Data Factory en Databricks con permisos mínimos de Unity Catalog, cinco jobs serverless con tiempo máximo, conexión `ls_databricks`, pipelines y disparador diario a las 02:00 de Bogotá.
- 2026-12-15: `infra/monitoreo.tf`: alertas por correo de fallo, resumen diario y anomalía de volumen, y libro de Azure Monitor con el historial de ejecuciones.
- 2026-12-15: `pipelines/operacion/`: utilidades comunes, `validar_volumen` (conciliación y ±30 % contra las últimas 7 ejecuciones) y `resumen_ejecucion`; tablas `control_volumen` y `ejecuciones_pipeline`.
- 2026-12-15: Evidencias de la Fase 4 en `docs/evidencias/fase4/`: ejecución completa, historial de cuatro ejecuciones y correos de fallo, resumen y volumen.
- 2026-12-15: `docs/alcance_y_uso_de_ia.md` (Fases 1 a 4 entregadas, Fase 5 no implementada, uso de IA) y `docs/arquitectura_5_fases.md`.
- 2026-12-15: `tests/test_orquestacion.py`: dependencias del DAG, espera exponencial, parámetros, tiempos máximos y datos de las alertas.
- 2026-12-15: README: sección «Por qué no hay despliegue continuo (CD)»: el tenant institucional no permite registrar aplicaciones en Entra ID, por lo que el CI valida y el despliegue se hace en local.

### Changed

- 2026-12-15: Silver y Gold ejecutan una tarea por tabla: un fallo se registra, omite solo lo que depende de él y no detiene lo demás. Un reintento del mismo lote no repite las tablas de Silver terminadas.
- 2026-12-15: Silver etiqueta cada fila en una sola pasada y usa una tabla intermedia en vez de `.cache()`: corre en cómputo serverless.
- 2026-12-15: `pl_bronze_ingesta`: `Reactivar_Fuente` despierta la base en pausa; `Consultar_Ventana` y `Copiar_a_Bronze` ya no reintentan por su cuenta (repetían errores no transitorios), lo hace el orquestador; los logs guardan el lote del maestro.

### Fixed

- 2026-12-15: El `apply` fallaba al crear varios notebooks en una carpeta nueva; ahora `databricks_directory` la crea antes.
- 2026-12-15: `fact_rutas` elegía al azar la zona de la ruta en caso de empate, y dos ejecuciones sobre los mismos datos podían diferir; ahora gana la zona de menor id.

### Security

- 2026-12-15: Un reproceso (A2) en una tabla con PII habría llegado a la tabla de errores sin seudonimizar; ahora la PII se trata antes de cualquier registro. No ocurrió en los datos cargados: A2 solo existe en `TMS_ENVIOS`.

## [0.4.0] - 2026-12-14 — Fase 3 completa

Autor: Joahan Hernández Granados

### Added

- 2026-12-14: `sql/04_verify_source_bronze.sql`: verifica que Data Factory solo tenga `db_datareader` y, por tabla, filas, rango de `fec_modificacion`, marcas en el futuro e índice sobre la marca de agua.
- 2026-12-14: `infra/adf.tf`: linked services de Azure SQL (versión 2.0 del conector, con `azapi`) y del Data Lake con identidad administrada, datasets parametrizados, semillas de `operaciones/config/` y despliegue del pipeline Bronze. Proveedor `Azure/azapi ~> 2.14`.
- 2026-12-14: Pipeline `pl_bronze_ingesta` (`pipelines/bronze/`): copia incremental por marca de agua de las 7 tablas a Parquet con 3 columnas de auditoría, partición `anio=/mes=/dia=`, log de ingesta, tabla de errores y resumen por lote; generado por `generar_pipeline.py`.
- 2026-12-14: `tests/test_pipeline_bronze.py`: el JSON versionado coincide con el generador, cubre las 7 tablas, columnas de auditoría, ventana acotada y nombres y dependencias válidos.
- 2026-12-14: Evidencias de la Fase 3 en `docs/evidencias/fase3/`.
- 2026-12-14: `pipelines/bronze/resumen_ingesta.ps1`: conciliación de la ingesta por tabla (filas, tamaño, duración, marcas) y errores del día, leídos del Data Lake con Entra ID.
- 2026-12-14: `sql/05_simulate_changes.sql`: simula un lote de operación en la fuente para probar la carga incremental.
- 2026-12-14: `infra/unity_catalog.tf` (proveedor `databricks ~> 1.147`): credencial con el Access Connector, ubicaciones externas por contenedor (Bronze de solo lectura), catálogo `logitrack_<entorno>`, esquemas `bronze`, `silver`, `gold` y `operaciones`, clúster de desarrollo de nodo único y notebook `pipelines/unity_catalog/validar_unity_catalog.py`; variable `unity_catalog_habilitado`.
- 2026-12-14: Rol Storage Blob Delegator sobre la cuenta del Data Lake para el Access Connector (`infra/roles.tf`): Unity Catalog firma con él las credenciales temporales; no da acceso a datos.
- 2026-12-14: Silver (`pipelines/silver/silver_transformar.py` e `infra/silver.tf`): deduplicación (A1, A2), estrategia de nulos por columna, reglas A3 a A10, integridad referencial, PII con HMAC-SHA256 y redacción (A11), tabla de errores `operaciones.err_pipeline` y reporte de calidad por ejecución; seeds en el Data Lake y clave HMAC en Key Vault.
- 2026-12-14: Gold (`pipelines/gold/gold_transformar.py`): 4 dimensiones, 5 hechos con las reglas R2 a R12, 5 agregaciones, `kpi_ejecutivos` y linaje de 5 campos; pruebas de calidad Q1 a Q9 (`pipelines/calidad/pruebas_calidad.py`); notebooks desplegados con `infra/gold.tf`.
- 2026-12-14: Capa Bronze completa: carga inicial conciliada (2 563 000 filas), carga incremental (1 305 filas), idempotencia (0 filas) y registro de prueba en la tabla de errores; evidencias 07 a 15.

### Fixed

- 2026-12-14: Silver multiplicaba filas al unir catálogos cuyas variantes solo difieren en mayúsculas (`tipos_vehiculo`, `segmentos_cliente`); la prueba Q1 lo detectó. Se deduplica la llave normalizada y una guarda impide escribir tablas con llaves repetidas.
- 2026-12-14: Unity Catalog no podía firmar credenciales temporales con roles solo por contenedor; se agregó Storage Blob Delegator sobre la cuenta.
- 2026-12-14: Linked service de Azure SQL vacío con `azurerm_data_factory_linked_custom_service`; se despliega con `azapi`.

### Changed

- 2026-12-14: README: Fase 3 completa; Silver y Gold se reconstruyen con sobrescritura atómica (no `MERGE`); calidad con validaciones propias en PySpark (no YAML); procesamiento en clúster de nodo único y serverless; versión 0.4.0.
- 2026-12-14: `data-generation/config.yaml`: se retira `dias_reservados_incremental`, que el generador nunca usó; la carga incremental se prueba con `sql/05_simulate_changes.sql`.
- 2026-12-13: README: arquitectura real (SQL Server local solo para validar la Fase 1, Azure SQL como fuente del pipeline, Bronze en Parquet con Data Factory, Silver y Gold en Delta con Databricks), estados de herramientas sin servicios provisionales, carga a Azure SQL en la puesta en marcha y supuesto S-04 corregido (la prueba incremental usa cambios simulados en la fuente).

## [0.3.0] - 2026-12-13 — Fase 2 completa

Autor: Joahan Hernández Granados

### Added

- 2026-12-13: `infra/bootstrap/00_verificar_suscripcion.ps1`: oferta de la suscripción, registro de proveedores de recursos, cuotas de vCPU y tamaños de VM de 4 vCPU utilizables en las 5 regiones permitidas.
- 2026-12-13: `infra/bootstrap/01_crear_backend.ps1`: backend remoto de Terraform en `rg-dataknow-bootstrap` (cuenta sin llaves compartidas, versionado, borrado suave, bloqueo `CanNotDelete`) y `infra/envs/<entorno>.backend.hcl`.
- 2026-12-13: Esqueleto de Terraform (`versions.tf`, `providers.tf`, `variables.tf`, `locals.tf`, `main.tf`, `outputs.tf`) con `azurerm` 5.16.0 y `random` 3.9.1 fijados en `.terraform.lock.hcl`.
- 2026-12-13: `infra/tf.ps1`: ejecuta `init`, `validate`, `plan`, `apply`, `output` y `destroy` por entorno con su backend y su archivo de variables.
- 2026-12-13: `infra/base.tf`: grupo de recursos, Log Analytics, Action Group por correo y presupuesto de la suscripción de USD 10 (avisos al 50 %, 80 % y 100 % pronosticado).
- 2026-12-13: `infra/datalake.tf`: ADLS Gen2 con contenedores `bronze`, `silver`, `gold` y `operaciones`, y diagnósticos de lectura, escritura y borrado.
- 2026-12-13: `infra/keyvault.tf`: Key Vault con RBAC, borrado suave y auditoría.
- 2026-12-13: `infra/sql.tf`: Azure SQL solo con Entra ID, base serverless `logitrack_source` con autopausa, firewall y auditoría hacia Log Analytics.
- 2026-12-13: `infra/compute.tf`, `infra/roles.tf` e `infra/diagnosticos.tf`: Data Factory, workspace de Databricks Premium, Access Connector, roles de mínimo privilegio por contenedor y registros de Data Factory y Databricks.
- 2026-12-13: Archivos de variables por entorno `infra/envs/dev.tfvars.example` y `prod.tfvars.example`.
- 2026-12-13: `data-generation/load.py --destino azure`: carga en Azure SQL con token de Entra ID de Azure CLI, reintentos ante la reanudación de la base y `--crear-tablas`.
- 2026-12-13: Pruebas de división de scripts T-SQL por `GO` y de comentarios de bloque bien cerrados en `tests/test_load.py`.
- 2026-12-13: `infra/scripts/validar_databricks.ps1` (validación A3) e `infra/scripts/resumen_plan.ps1` (evidencia del plan de prod).
- 2026-12-13: Documentación: `infra/README.md`, `docs/recursos_azure.md` y `docs/evidencias/fase2/` con su README.
- 2026-12-13: Outputs de inventario (`recursos`) y de identidades, Log Analytics, Databricks y tipo de nodo, para que los scripts del pipeline consuman todos los recursos.
- 2026-12-13: Integración continua en `.github/workflows/ci.yml`: pre-commit, pytest, `terraform fmt` y `terraform validate`.

### Changed

- 2026-12-13: Región de todos los recursos de `southcentralus` a `centralus`: en `southcentralus` la suscripción solo puede usar VMs ARM que Databricks no ofrece.
- 2026-12-13: Convención de nombres `<tipo>-dataknow-<entorno>-cus`.
- 2026-12-13: `.env.example` y `sql/README.md` con la conexión a Azure SQL.

### Fixed

- 2026-12-13: Comentario de `sql/02_create_tables.sql` que contenía `*/` y cerraba el bloque antes de tiempo; `sqlcmd` lo ignoraba en la Fase 1.
- 2026-12-13: Espacios al final de las líneas en las evidencias generadas por los scripts de PowerShell.
- 2026-12-13: `public_network_access_enabled` (obsoleto en `azurerm` 5.x) reemplazado por `public_network_access` en el Data Lake.

### Security

- 2026-12-13: Sin contraseñas ni llaves en la solución: Storage sin llaves compartidas, SQL solo con Entra ID, identidades administradas para Data Factory y Databricks.
- 2026-12-13: Usuarios locales de SFTP/NFS desactivados en el Data Lake.

## [0.2.0] - 2026-12-13 — Fase 1 completa

Autor: Joahan Hernández Granados

### Added

- 2026-12-13: DDL de la base fuente `logitrack_source` (`sql/01_create_database.sql` y `sql/02_create_tables.sql`) con las 7 tablas del Escenario D y la columna técnica `fec_modificacion`.
- 2026-12-13: Diccionario de datos de la fuente en `docs/diccionario_fuente.md`.
- 2026-12-13: Diagrama entidad-relación de la base fuente en `docs/diagrama_er.md`, con fuente Mermaid (`docs/diagrama_er.mmd`) e imagen PNG.
- 2026-12-13: `data-generation/config.yaml` con semilla, fechas, volúmenes, distribuciones, nulos, anomalías y formatos de salida.
- 2026-12-13: Catálogos de referencia en `data-generation/seeds/` (ciudades, motivos de fallo, tipos de vehículo, segmentos de cliente y tipos de novedad).
- 2026-12-13: Dependencia `holidays` para calcular el siguiente día hábil con festivos de Colombia.
- 2026-12-13: Generador `data-generation/generate.py`: 7 tablas con semilla fija, estacionalidad, señales ocultas, nulos controlados, 11 anomalías (A1 a A11), salida en CSV, JSON Lines y Parquet, y manifiesto de anomalías.
- 2026-12-13: Pruebas `tests/test_generate.py` (reproducibilidad, formatos, volúmenes, integridad referencial, nulos, anomalías y tasa de fallo).
- 2026-12-13: Script de carga `data-generation/load.py`: lee CSV, JSON Lines y Parquet por lotes, toma el esquema de `INFORMATION_SCHEMA`, valida tipos y longitudes, y carga con `fast_executemany` en una transacción por tabla (idempotente).
- 2026-12-13: Pruebas `tests/test_load.py` que validan sin SQL Server que cada archivo cabe en el DDL; fixtures compartidas en `tests/conftest.py`.
- 2026-12-13: `sql/03_verify_load.sql`: conteo por tabla contra el mínimo, cobertura temporal y anomalías presentes en la fuente.
- 2026-12-13: Evidencias de la Fase 1 en `docs/evidencias/fase1/` (capturas y resultado en texto).

### Changed

- 2026-12-13: `config.yaml`: ventana de hora programada, desfase del primer intento, días hábiles, horas de ruta derivadas de los intentos y `prob_novedad_devolucion` de 0,80 a 0,30 para que las devoluciones quepan en las 150 000 novedades.

## [0.1.0] - 2026-12-13

Autor: Joahan Hernández Granados

### Added

- Estructura inicial del repositorio: `data-generation/`, `docs/`, `infra/`, `orchestration/`, `pipelines/`, `sql/`, `tests/` y `.github/workflows/`.
- README con la declaración del sector (Escenario D — LogiTrack), la plataforma (Microsoft Azure, `southcentralus`) y la justificación de ambas.
- Archivos base de calidad y seguridad: `.gitignore`, `.gitattributes`, `.editorconfig`, `.env.example`, `pyproject.toml` (Ruff y pytest) y `.pre-commit-config.yaml` (Ruff, gitleaks y validaciones básicas).
- Dependencias de Python en `requirements.txt` y `requirements-dev.txt`.

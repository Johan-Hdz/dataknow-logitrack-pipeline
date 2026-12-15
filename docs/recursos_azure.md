# Recursos de Azure

La solución crea 34 recursos con Terraform en el entorno `dev` y 4 con el script de bootstrap. Todos están en la región **Central US (`centralus`)**, salvo el Action Group y el presupuesto, que son globales. Corte: 2026-12-13.

- **Código:** [`infra/`](../infra/README.md). La columna *Archivo* indica dónde se define cada recurso.
- **Evidencia:** [`docs/evidencias/fase2/`](evidencias/fase2/README.md).
- **Nombres:** `<tipo>-dataknow-<entorno>-cus`. Storage, Key Vault, SQL y Data Factory exigen nombres únicos en todo Azure y llevan el sufijo aleatorio `8u4p`; Storage y Key Vault no admiten guiones.

## Recursos principales (entorno dev)

| Recurso | Nombre | Tipo de Azure | Región | Propósito en la solución | Archivo |
| --- | --- | --- | --- | --- | --- |
| Grupo de recursos | `rg-dataknow-dev-cus` | Resource group | centralus | Agrupa todos los recursos del entorno para permisos, costos y limpieza | `base.tf` |
| Log Analytics | `log-dataknow-dev-cus` | Log Analytics workspace | centralus | Destino central de registros y auditoría: accesos a datos, secretos y SQL, ejecuciones de Data Factory y Databricks; base del monitoreo de la Fase 4 | `base.tf` |
| Action Group | `ag-dataknow-dev-cus` | Monitor action group | Global | Envía por correo las alertas de fallo del pipeline, de anomalías de volumen y del presupuesto | `base.tf` |
| Presupuesto | `budget-dataknow-suscripcion` | Consumption budget | Global (suscripción) | USD 10 al mes con avisos al 50 %, 80 % y 100 % pronosticado; cubre también las VMs de Databricks | `base.tf` |
| Data Lake | `stdataknowdevcus8u4p` | Storage account (ADLS Gen2) | centralus | Almacenamiento de las capas Medallion en Delta Lake; sin llaves compartidas | `datalake.tf` |
| Contenedor | `bronze` | Blob container | centralus | Copia cruda de la fuente con columnas de auditoría, particionada por fecha de ingesta | `datalake.tf` |
| Contenedor | `silver` | Blob container | centralus | Datos limpios, tipados, deduplicados y con PII enmascarada | `datalake.tf` |
| Contenedor | `gold` | Blob container | centralus | Modelo dimensional, reglas de negocio y KPIs; única capa visible para el Analista | `datalake.tf` |
| Contenedor | `operaciones` | Blob container | centralus | Logs de ingesta, reportes de calidad, tabla de errores y marcas de agua | `datalake.tf` |
| Key Vault | `kvdataknowdevcus8u4p` | Key vault | centralus | Gestor de secretos con RBAC (por ejemplo, el webhook de notificaciones de la Fase 4) | `keyvault.tf` |
| Servidor SQL | `sql-dataknow-dev-cus-8u4p` | SQL server | centralus | Servidor lógico de la fuente; solo autenticación de Entra ID | `sql.tf` |
| Base de datos | `logitrack_source` | SQL database (General Purpose serverless) | centralus | Fuente relacional del pipeline con las 7 tablas de LogiTrack (2 563 000 filas); se pausa sola tras 60 min | `sql.tf` |
| Data Factory | `adf-dataknow-dev-cus-8u4p` | Data factory (V2) | centralus | Orquestación: extrae de SQL a Bronze, lanza los notebooks y programa la ejecución diaria a las 02:00 | `compute.tf` |
| Workspace de Databricks | `dbw-dataknow-dev-cus` | Azure Databricks service (Premium) | centralus | Transformaciones Silver y Gold con PySpark y Delta; Unity Catalog activo | `compute.tf` |
| Access Connector | `dbac-dataknow-dev-cus` | Access connector for Azure Databricks | centralus | Identidad administrada con la que Databricks lee Bronze y escribe Silver, Gold y operaciones | `compute.tf` |

## Recursos de la orquestación (Fase 4, entorno dev)

| Recurso | Nombre | Región | Propósito | Archivo |
| --- | --- | --- | --- | --- |
| Pipelines de Data Factory | `pl_maestro_logitrack`, `pl_tarea_bronze`, `pl_tarea_databricks` | centralus | DAG diario y tareas con reintentos de espera exponencial | `orquestacion.tf` |
| Disparador | `tr_diario_0200_bogota` | centralus | Ejecución diaria a las 02:00 `America/Bogota` | `orquestacion.tf` |
| Conexión de Data Factory | `ls_databricks` | centralus | Lanza los jobs con la identidad administrada | `orquestacion.tf` |
| Jobs de Databricks (5) | `job_validar_volumen_dev`, `job_silver_dev`, `job_gold_dev`, `job_pruebas_calidad_dev`, `job_resumen_dev` | centralus | Ejecutan los notebooks en cómputo serverless | `orquestacion.tf` |
| Reglas de alerta (3) | `alr-dataknow-dev-cus-fallo`, `-volumen`, `-resumen` | centralus | Correos de fallo, anomalía de volumen y resumen diario | `monitoreo.tf` |
| Libro de Azure Monitor | *LogiTrack - Monitoreo del pipeline (dev)* | centralus | Historial de ejecuciones, tareas, registros e intentos | `monitoreo.tf` |

## Recursos de soporte (entorno dev)

| Recurso | Nombre | Región | Propósito | Archivo |
| --- | --- | --- | --- | --- |
| Regla de firewall SQL | `ip-<tu IP>` | centralus | Permite la carga inicial desde la máquina local | `sql.tf` |
| Regla de firewall SQL | `AllowAllWindowsAzureIps` | centralus | Permite a Data Factory conectarse a SQL (regla especial `0.0.0.0`) | `sql.tf` |
| Política de auditoría SQL | Extended auditing policy del servidor | centralus | Envía las consultas auditadas a Log Analytics | `sql.tf` |
| Diagnósticos (5) | `diag-a-log-analytics` en el Data Lake, Key Vault, SQL `master`, Data Factory y Databricks | centralus | Registros y auditoría hacia Log Analytics | `datalake.tf`, `keyvault.tf`, `sql.tf`, `diagnosticos.tf` |
| Asignaciones de rol (11) | Ver la tabla de permisos | — | Mínimo privilegio por componente | `datalake.tf`, `keyvault.tf`, `roles.tf` |
| Sufijo aleatorio | `8u4p` | — | Hace únicos los nombres globales; queda fijo en el estado | `main.tf` |

## Permisos (asignaciones de rol)

| Identidad | Rol | Alcance | Para qué |
| --- | --- | --- | --- |
| Usuario que despliega (Ingeniero de Datos) | Storage Blob Data Contributor | Cuenta del Data Lake | Leer y escribir datos (ser Owner no da acceso a los datos) |
| Usuario que despliega | Key Vault Administrator | Key Vault | Crear y administrar secretos |
| Data Factory | Storage Blob Data Contributor | Contenedores `bronze` y `operaciones` | Escribir la copia cruda y el log de ingesta |
| Data Factory | Key Vault Secrets User | Key Vault | Leer secretos, nunca escribirlos |
| Data Factory | Contributor | Workspace de Databricks | Ejecutar notebooks con su identidad, sin token personal |
| Data Factory | `db_datareader` (rol de base de datos) | `logitrack_source` | Leer la fuente; se aplica con T-SQL (output `sql_permisos_data_factory`) |
| Access Connector | Storage Blob Data Reader | Contenedor `bronze` | Leer Bronze sin poder modificarla |
| Access Connector | Storage Blob Data Contributor | Contenedores `silver`, `gold` y `operaciones` | Escribir las capas transformadas y los reportes |
| Access Connector | Storage Blob Delegator | Cuenta del Data Lake | Solo pedir la clave de delegación con la que Unity Catalog firma credenciales temporales; no da acceso a datos (Fase 3, paso 3.7) |

## Recursos creados fuera de Terraform

| Recurso | Nombre | Región | Quién lo crea | Propósito |
| --- | --- | --- | --- | --- |
| Grupo de recursos | `rg-dataknow-bootstrap` | centralus | `infra/bootstrap/01_crear_backend.ps1` | Contiene el estado de Terraform, separado de los recursos que Terraform administra |
| Cuenta de almacenamiento | `sttfdataknow3911` | centralus | `01_crear_backend.ps1` | Estado remoto de Terraform: sin llaves compartidas, con versionado, borrado suave de 7 días y bloqueo `CanNotDelete` |
| Contenedor | `tfstate` | centralus | `01_crear_backend.ps1` | Claves `dataknow-logitrack/dev.tfstate` y `prod.tfstate` |
| Grupo de recursos administrado | `rg-dataknow-dev-cus-databricks` | centralus | Azure Databricks (nombre definido en `compute.tf`) | Red, almacenamiento interno y VMs de los clústeres; Azure lo bloquea contra cambios manuales |
| Contenedor | `$logs` | centralus | Azure Storage | Registros clásicos de Storage; aparece en el portal junto a las capas y no lo usa la solución |

## Entorno prod

`prod` usa el mismo código con su propio estado y crea 32 recursos con nombres `-prod-` y otro sufijo aleatorio: `rg-dataknow-prod-cus`, `log-dataknow-prod-cus`, `ag-dataknow-prod-cus`, `dbw-dataknow-prod-cus`, `dbac-dataknow-prod-cus`, etc. No crea el presupuesto (lo administra dev) ni reglas de firewall para IPs personales. Solo se ejecutó `plan`, sin `apply`: [`17_plan_prod.txt`](evidencias/fase2/17_plan_prod.txt).

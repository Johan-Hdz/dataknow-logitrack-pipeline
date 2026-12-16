# infra — Infraestructura como código (Fase 2)

Terraform crea en Microsoft Azure todos los recursos de la solución, con estado remoto, dos entornos (`dev` y `prod`) y sin credenciales en el código. Todo el acceso entre servicios usa identidades de Microsoft Entra ID.

- **Herramienta:** Terraform ≥ 1.17 con los proveedores `hashicorp/azurerm` 5.x, `hashicorp/random` 3.x, `Azure/azapi` 2.x (lo que `azurerm` no soporta) y `databricks/databricks` 1.x (versiones exactas en `.terraform.lock.hcl`).
- **Región:** `centralus`. La suscripción Azure for Students solo permite 5 regiones y en `southcentralus` no hay VMs x86 de 4 vCPU para Databricks; ver [`01_verificacion_suscripcion.txt`](../docs/evidencias/fase2/01_verificacion_suscripcion.txt).
- **Lista de recursos con nombre, región y propósito:** [`docs/recursos_azure.md`](../docs/recursos_azure.md).
- **Evidencias del despliegue:** [`docs/evidencias/fase2/`](../docs/evidencias/fase2/README.md).

## Por qué Terraform

- Los estándares del enunciado (estado remoto, variables por entorno, outputs) están pensados para Terraform.
- `azurerm` se autentica con la sesión de Azure CLI: no hace falta registrar una aplicación en Entra ID, que el tenant institucional no permite.
- Bicep era válido, pero no tiene estado propio ni `plan` con el mismo detalle.

## Estructura

| Archivo | Contenido |
| --- | --- |
| `versions.tf` | Versiones de Terraform y proveedores; backend `azurerm` parcial |
| `providers.tf` | Proveedor `azurerm` sin registro automático de servicios, Storage con Entra ID, protecciones de Key Vault y grupos de recursos |
| `variables.tf` | Todas las variables, con descripción y validación |
| `locals.tf` | Convención de nombres `<tipo>-dataknow-<entorno>-<región>` y etiquetas comunes |
| `main.tf` | Sufijo aleatorio estable para nombres globales e identidad que ejecuta Terraform |
| `base.tf` | Grupo de recursos, Log Analytics, Action Group y presupuesto de la suscripción |
| `datalake.tf` | ADLS Gen2 con contenedores `bronze`, `silver`, `gold` y `operaciones`, y su auditoría |
| `keyvault.tf` | Key Vault con RBAC y auditoría |
| `sql.tf` | Azure SQL (servidor solo Entra ID, base serverless `logitrack_source`), firewall y auditoría |
| `compute.tf` | Data Factory, workspace de Databricks y Access Connector |
| `roles.tf` | Asignaciones de rol de mínimo privilegio por contenedor |
| `diagnosticos.tf` | Registros de Data Factory y Databricks hacia Log Analytics |
| `unity_catalog.tf` | Fase 3: credencial de almacenamiento, ubicaciones externas, catálogo `logitrack_<entorno>`, esquemas, clúster de desarrollo y notebooks de Databricks (proveedor `databricks`) |
| `silver.tf` | Fase 3: seeds en `operaciones/seeds/`, clave HMAC (Key Vault y ámbito de secretos de Databricks) y notebook de Silver |
| `gold.tf` | Fase 3: notebooks de Gold y de pruebas de calidad |
| `orquestacion.tf` | Fase 4: identidad y permisos de Data Factory en Databricks y Unity Catalog, jobs serverless, pipelines del DAG y disparador diario |
| `monitoreo.tf` | Fase 4: alertas por correo (fallo, resumen y volumen) y libro de Azure Monitor |
| `adf.tf` | Fase 3: linked services (Azure SQL y Data Lake con identidad administrada), datasets parametrizados, semillas de `operaciones/config/` y pipeline Bronze (JSON de `pipelines/bronze/`) |
| `outputs.tf` | Nombres, URLs e ids que usan los scripts del pipeline |
| `envs/<entorno>.backend.hcl` | Dónde vive el estado de cada entorno (generados por el bootstrap, sin secretos) |
| `envs/<entorno>.tfvars.example` | Plantillas de variables; los `.tfvars` reales están en `.gitignore` |
| `tf.ps1` | Ejecuta Terraform por entorno con su backend y sus variables |
| `bootstrap/00_verificar_suscripcion.ps1` | Verifica oferta, proveedores de recursos, cuotas y tamaños de VM |
| `bootstrap/01_crear_backend.ps1` | Crea la cuenta del estado remoto |
| `scripts/validar_databricks.ps1` | Arranca y termina un clúster de prueba |
| `scripts/resumen_plan.ps1` | Resume un plan guardado como evidencia |

## Requisitos

| Herramienta | Versión probada | Instalación |
| --- | --- | --- |
| Terraform | 1.17.3 | `winget install --id Hashicorp.Terraform -e` |
| Azure CLI | 2.x | `winget install --id Microsoft.AzureCLI -e` |
| PowerShell | 5.1 o 7 | Incluido en Windows |
| Python y ODBC Driver 18 for SQL Server | 3.11+ | Solo para cargar los datos (paso 6) |

Permisos: rol **Owner** en la suscripción (crea asignaciones de rol) y una cuenta de Entra ID con MFA.

> Después de instalar Terraform hay que cerrar VS Code por completo: la terminal integrada conserva el PATH de cuando se abrió.

## Despliegue paso a paso

Todos los comandos se ejecutan en PowerShell desde la raíz del repositorio.

### 1. Iniciar sesión y verificar la suscripción

```powershell
az login
.\infra\bootstrap\00_verificar_suscripcion.ps1
```

El script registra los proveedores de recursos que faltan (`azurerm` 5.x no los registra por su cuenta) y lista los tamaños de VM de 4 vCPU que la suscripción puede usar en cada región permitida.

### 2. Crear el backend remoto (una sola vez por suscripción)

```powershell
.\infra\bootstrap\01_crear_backend.ps1
```

Crea `rg-dataknow-bootstrap` y una cuenta `sttfdataknow<sufijo>` sin llaves compartidas, con versionado, borrado suave y bloqueo `CanNotDelete`; te asigna *Storage Blob Data Contributor* sobre ella y genera `infra/envs/dev.backend.hcl` y `prod.backend.hcl`. Si el nombre está ocupado: `-Sufijo abcd`.

El estado nunca se guarda en el repositorio: `*.tfstate` está en `.gitignore`.

### 3. Preparar las variables del entorno

```powershell
Copy-Item infra\envs\dev.tfvars.example infra\envs\dev.tfvars
Invoke-RestMethod https://api.ipify.org   # tu IP pública para el firewall de SQL
```

Completa en `dev.tfvars`: `correo_alertas`, `sql_admin_entra_login` (tu usuario de Entra ID) y `sql_ips_permitidas`. No contiene secretos.

### 4. Validar, planear y aplicar

```powershell
.\infra\tf.ps1 dev validate
.\infra\tf.ps1 dev plan
.\infra\tf.ps1 dev apply
```

`tf.ps1` toma la suscripción de `az account show` (variable `ARM_SUBSCRIPTION_ID`), ejecuta `init -reconfigure` con el backend del entorno y usa siempre su `.tfvars`. `plan` guarda el plan y `apply` aplica exactamente ese plan. El despliegue de la Fase 2 creó 34 recursos en dev (32 en el plan de prod) en unos 10 minutos; las Fases 3 y 4 agregan Unity Catalog, notebooks, jobs, pipelines y alertas, así que el total es mayor. Databricks y Log Analytics son los más lentos.

Revisa el plan antes de aplicar: si dice `must be replaced` o `to destroy` sobre SQL o el Data Lake, se perderían datos.

### 5. Dar a Data Factory lectura sobre la base (una vez)

`azurerm` no administra usuarios de base de datos. El T-SQL sale de un output:

```powershell
terraform -chdir=infra output -raw sql_permisos_data_factory
```

Ejecútalo en el portal: base `logitrack_source` → **Editor de consultas** → autenticación de Microsoft Entra. Usa `CREATE USER … WITH OBJECT_ID`, así el servidor no necesita permisos sobre Microsoft Graph.

### 6. Cargar la base fuente

```powershell
python data-generation/generate.py      # si aún no existen los archivos
$env:AZURE_SQL_SERVER = terraform -chdir=infra output -raw sql_servidor_fqdn
python data-generation/load.py --destino azure --crear-tablas
```

`load.py` usa un token de Entra ID de Azure CLI (sin contraseña) y reintenta si la base serverless está saliendo de la pausa. Carga 2 563 000 filas en unos 10 minutos.

### 7. Validar Databricks

Entra una vez al workspace desde el navegador (`terraform -chdir=infra output -raw databricks_url`) y ejecuta:

```powershell
.\infra\scripts\validar_databricks.ps1
```

Comprueba que el workspace ofrece el tipo de nodo, arranca un clúster de nodo único y lo termina.

### 8. Probar las conexiones de Data Factory (Fase 3)

`adf.tf` crea las conexiones y los datasets con el mismo `.\infra\tf.ps1 dev plan` y `apply`. Para probarlas: Data Factory Studio → **Administrar** → **Servicios vinculados**:

| Servicio vinculado | Prueba | Resultado esperado |
| --- | --- | --- |
| `ls_sql_logitrack` | **Probar conexión** | Correcto (requiere el paso 5) |
| `ls_datalake` | **A la ruta de acceso de archivo** → **Sistema de archivos** = `bronze` (directorio vacío) → **Prueba de conexión** | Correcto |

La prueba de `ls_datalake` *al servicio vinculado* falla con 403 y es lo esperado: lista todos los contenedores de la cuenta y Data Factory solo tiene permisos sobre `bronze` y `operaciones` (`roles.tf`).

Si **Sistema de archivos** queda vacío, Data Factory prueba un contenedor llamado `testconnection`, que no existe ni tiene permisos, y también responde 403 (`AuthorizationPermissionMismatch`).

No uses **Guardar** en el Studio: estos objetos los administra Terraform y un cambio manual se perdería en el siguiente `apply`.

### 9. Unity Catalog (Fase 3)

`unity_catalog.tf` usa el proveedor `databricks` con la sesión de Azure CLI. Requisitos: haber entrado una vez al workspace (paso 7) y que el workspace tenga Unity Catalog habilitado automáticamente; en ese caso los administradores del workspace pueden crear credenciales, ubicaciones externas y catálogos.

En un entorno cuyo workspace aún no existe (el `plan` de prod), `unity_catalog_habilitado = false` en su `.tfvars`.

Validación: en el workspace, abre `/Shared/dataknow/unity_catalog/validar_unity_catalog`, conéctalo al clúster `dev-dataknow-<entorno>-cus` y ejecuta todo. Detalle en [`pipelines/unity_catalog/README.md`](../pipelines/unity_catalog/README.md).

### 10. Orquestación (Fase 4)

`orquestacion.tf` y `monitoreo.tf` se despliegan con el mismo `plan` y `apply`. Comprobaciones después del `apply`:

| Dónde | Qué debe verse |
| --- | --- |
| Data Factory Studio → **Administrar** → **Servicios vinculados** → `ls_databricks` | **Probar conexión** correcta |
| Data Factory Studio → **Administrar** → **Desencadenadores** | `tr_diario_0200_bogota` iniciado |
| Databricks → **Jobs** → cada `job_*_dev` | *Run as* = `adf-dataknow-dev-cus-…` |

Después, verifica el correo de `correo_alertas` con el código que envía Azure (portal → Action Group `ag-dataknow-<entorno>-cus` → **Notificaciones** → *Verificado*). Sin ese paso no llega ninguna alerta.

`disparador_activo = false` detiene la ejecución diaria sin borrarla. Para cambiar el horario hay que detenerlo antes: Azure no permite modificar un disparador iniciado.

## Entornos

| | dev | prod |
| --- | --- | --- |
| Estado remoto | `dataknow-logitrack/dev.tfstate` | `dataknow-logitrack/prod.tfstate` |
| Variables | `envs/dev.tfvars` | `envs/prod.tfvars` |
| Despliegue | `apply` | Solo `plan` ([`17_plan_prod.txt`](../docs/evidencias/fase2/17_plan_prod.txt)), para no duplicar el gasto |
| Log Analytics | Tope de 0,5 GB/día | Sin tope |
| Presupuesto de la suscripción | Lo administra este estado | No (ya lo administra dev) |
| Key Vault | Sin protección contra purga | Con protección contra purga |
| Firewall de SQL | Tu IP + servicios de Azure | Solo servicios de Azure |
| Databricks | Nodos con IP pública (sin NAT Gateway) | Conectividad segura, sin IP pública |

Después de un `plan` de prod, `.\infra\tf.ps1 dev init` deja Terraform apuntando otra vez a dev para los comandos `terraform -chdir=infra output`.

## Variables

| Variable | Por defecto | Descripción |
| --- | --- | --- |
| `entorno` | — | `dev` o `prod` |
| `region` | `centralus` | Una de las 5 regiones permitidas por la suscripción |
| `proyecto` | `dataknow` | Prefijo de todos los nombres |
| `etiquetas_adicionales` | `{}` | Etiquetas extra en todos los recursos |
| `correo_alertas` | — | Destinatario del Action Group y del presupuesto |
| `log_retencion_dias` | `30` | Retención de Log Analytics |
| `log_cuota_diaria_gb` | `0.5` | Tope diario de ingesta; `-1` sin tope |
| `gestionar_presupuesto_suscripcion` | `false` | Si este estado crea el presupuesto de la suscripción |
| `presupuesto_mensual_usd` | `10` | Monto del presupuesto (avisos al 50 %, 80 % y 100 % pronosticado) |
| `presupuesto_fecha_inicio` | `2026-12-01T00:00:00Z` | Primer día de un mes |
| `datalake_replicacion` | `LRS` | Replicación de la cuenta del Data Lake |
| `datalake_contenedores` | `bronze, silver, gold, operaciones` | Contenedores del Data Lake |
| `borrado_suave_dias` | `7` | Blobs, contenedores y secretos recuperables |
| `kv_proteccion_purga` | `false` | Protección contra purga del Key Vault |
| `sql_admin_entra_login` | — | Administrador de Entra ID del servidor SQL |
| `sql_ips_permitidas` | `[]` | IPs públicas permitidas en el firewall |
| `sql_permitir_servicios_azure` | `true` | Regla `0.0.0.0` para Data Factory |
| `sql_sku` | `GP_S_Gen5_2` | General Purpose serverless, hasta 2 vCores |
| `sql_min_vcores` | `0.5` | vCores mínimos activos |
| `sql_autopausa_minutos` | `60` | Pausa por inactividad |
| `sql_tamano_max_gb` | `5` | Tamaño máximo de la base |
| `databricks_sku` | `premium` | RBAC, Unity Catalog y auditoría |
| `databricks_no_public_ip` | `false` | Conectividad segura (crea NAT Gateway) |
| `disparador_activo` | `true` | Inicia o detiene el disparador diario de las 02:00 de Bogotá |
| `alertas_frecuencia` | `PT5M` | Cada cuánto se evalúan las alertas por correo |
| `databricks_tipo_nodo` | `Standard_D4ds_v4` | Tamaño del nodo único; lo leen `validar_databricks.ps1` y los clústeres de trabajo |

## Outputs

`terraform -chdir=infra output` (o `-json` para los scripts) devuelve:

| Output | Uso en el pipeline |
| --- | --- |
| `recursos` | Inventario: nombre e id de Azure de los 11 recursos principales |
| `entorno`, `region`, `prefijo_nombres`, `grupo_recursos` | Contexto del despliegue |
| `log_analytics_workspace_id`, `log_analytics_customer_id`, `action_group_id` | Alertas y consultas de monitoreo (Fase 4) |
| `datalake_nombre`, `datalake_dfs_endpoint`, `datalake_contenedores` | Rutas `abfss://` de Bronze, Silver, Gold y operaciones |
| `key_vault_nombre`, `key_vault_uri` | Lectura de secretos desde Data Factory |
| `sql_servidor_fqdn`, `sql_base_datos`, `sql_permisos_data_factory` | Conexión a la fuente y permiso de lectura de Data Factory |
| `data_factory_nombre`, `data_factory_principal_id` | Despliegue de pipelines y permisos |
| `databricks_url`, `databricks_workspace_id`, `databricks_tipo_nodo` | Notebooks y clústeres de trabajo |
| `databricks_access_connector_id`, `databricks_access_connector_principal_id` | Credencial de almacenamiento de Unity Catalog |
| `unity_catalog` | Catálogo, esquemas, ubicaciones externas, credencial e id del clúster de desarrollo |
| `data_factory_linked_services`, `data_factory_datasets`, `data_factory_pipelines` | Nombres de las conexiones, datasets y pipelines de Data Factory |
| `databricks_jobs`, `data_factory_client_id` | Jobs que lanza Data Factory e identidad con la que aparece en Databricks |
| `tablero_monitoreo` | Nombre del libro con el historial de ejecuciones |

## Seguridad

- **Sin credenciales en código, variables ni historial:** Storage sin llaves compartidas, SQL solo con Entra ID, Key Vault con RBAC; los servicios usan identidades administradas. `gitleaks` corre en cada commit.
- **Mínimo privilegio:** roles de datos por contenedor. Data Factory escribe solo en `bronze` y `operaciones`; Databricks lee `bronze` y escribe `silver`, `gold` y `operaciones`.
- **Auditoría:** accesos a blobs, secretos y consultas SQL, y ejecuciones de Data Factory y Databricks llegan a Log Analytics.
- **Red:** Storage, Key Vault y SQL aceptan red pública porque Databricks sin VNet propia, Data Factory y la máquina local deben alcanzarlos; restringirla exige VNet, Private Endpoints y NAT con costo fijo. La protección está en la identidad. Es la principal diferencia frente a un despliegue productivo.

## Costos y limpieza

- Presupuesto de USD 10 con avisos al 50 %, 80 % y 100 % pronosticado. La suscripción de estudiante tiene límite de gasto: no cobra a ninguna tarjeta.
- Costos variables: la base SQL se pausa sola tras 60 minutos y los clústeres de Databricks se apagan a los 10 minutos.
- Borrar el entorno: `.\infra\tf.ps1 dev destroy` (pide confirmación escrita). El backend no se borra con Terraform: quita el bloqueo `no-borrar-estado` y elimina `rg-dataknow-bootstrap` a mano solo cuando ya no se necesite el estado.

## Problemas conocidos

| Síntoma | Causa | Solución |
| --- | --- | --- |
| `terraform` no se reconoce | PATH heredado por la terminal de VS Code | Cerrar VS Code por completo o `$env:Path += ";" + [Environment]::GetEnvironmentVariable("Path", "User")` |
| `No se esperaba -o en este momento` | `az` es `az.cmd` en Windows y `cmd.exe` interpreta `( ) \| < >` en `--query` | Filtrar el JSON en PowerShell |
| `Error acquiring the state lock` | Una ejecución se interrumpió | `terraform -chdir=infra force-unlock <ID>`, solo si no hay otra ejecución |
| Error 40613 al conectar a SQL | La base serverless se está reanudando | Esperar un minuto; `load.py` reintenta solo |
| Las alertas se disparan pero no llega el correo | La dirección del Action Group no está verificada | Confirmar el código; si venció, reenviarlo desde el Action Group |
| Databricks responde 403 | El usuario aún no entró al workspace | Abrir la URL del workspace una vez |

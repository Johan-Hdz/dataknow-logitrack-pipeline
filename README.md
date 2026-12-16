# DataKnow · LogiTrack — End-to-End Data Pipeline

Prueba técnica para el perfil **Ingeniero de Datos** (DataKnow). Pipeline de datos end-to-end con arquitectura Medallion (Bronze, Silver, Gold) sobre Microsoft Azure.

> [!IMPORTANT]
> **Empieza por [Alcance de la entrega y uso de IA](docs/alcance_y_uso_de_ia.md).** Se entregan las Fases 1 a 4; la Fase 5 no se implementó y ahí explico por qué. También indica qué sabía antes de la prueba y en qué me ayudó la IA.

## 1. Declaración: sector y plataforma

| Decisión | Elección |
| --- | --- |
| Sector | **Escenario D — Logística y cadena de suministro** (LogiTrack S.A.S., última milla en 10 ciudades de Colombia) |
| Plataforma cloud | **Microsoft Azure** (suscripción Azure for Students), región `centralus` |
| IaC | **Terraform** con el proveedor `azurerm` y estado remoto en Azure Blob Storage |

### Por qué el escenario D

- Las reglas de negocio vienen con fórmulas explícitas: score ponderado con pesos, rangos de retraso y umbral de alerta por zona.
- Dominio de comprensión inmediata (envíos, intentos, zonas); no exige conocimiento regulatorio (A) ni clínico (C).
- Volúmenes mínimos coherentes entre sí: 2 M de envíos ÷ 100 k rutas ≈ 20 envíos por ruta; 300 k calificaciones = 15 % de los envíos.
- El enunciado entrega los parámetros para generar datos realistas sin inventarlos: 14,3 % de entregas fallidas, causas 41/27/18/9/5 %, picos de 90 000 envíos en noviembre–diciembre y corte de SLA a las 10:00.
- Descartes: A por desconocimiento del negocio bancario y falta de la tabla regulatoria de provisiones; B queda como respaldo (sus volúmenes de inventario no cierran: 750 000 snapshots no cubren 5 000 artículos × 150 tiendas × 365 días); C exige catálogos clínicos (CIE-10, crónicos) que el enunciado no define.

### Por qué Microsoft Azure

- Coincide con los recursos mínimos del enunciado para Azure: ADLS Gen2 con contenedores bronze/silver/gold, Data Factory o Databricks, Key Vault, Log Analytics y Action Group.
- IaC completa con `azurerm` usando la sesión de Azure CLI, sin registrar aplicaciones en Entra ID.
- Costo controlado con el crédito de Azure for Students y presupuesto de USD 10 con alertas al 50 % y 80 %.
- Microsoft Fabric se evaluó primero y se descartó: el proveedor de Terraform para Fabric exige registrar una aplicación en Entra ID y el tenant institucional lo bloquea (`Insufficient privileges to complete the operation`). Sin IaC no se cumple la Fase 2.
- AWS y GCP se descartaron: cuenta nueva, más servicios que coordinar y orquestación gestionada con costo por hora (MWAA, Cloud Composer).

### Desviación documentada: región

La guía de cuentas recomienda East US o West Europe. La suscripción Azure for Students aplica la política *Allowed resource deployment regions* y solo permite `southcentralus`, `centralus`, `canadacentral`, `westus` y `westus3`; crear recursos en East US falla con `RequestDisallowedByAzure`. La región es una variable parametrizada de Terraform.

La primera elección fue `southcentralus`, la permitida más cercana a México. La verificación de la Fase 2 ([`01_verificacion_suscripcion.txt`](docs/evidencias/fase2/01_verificacion_suscripcion.txt)) mostró que ahí la suscripción solo puede usar VMs de 4 vCPU Burstable con procesador ARM (`Standard_B4ps_v2`), que Databricks no ofrece como tipo de nodo; los tamaños x86 tienen la restricción `NotAvailableForSubscription`. **Todos los recursos se despliegan en `centralus` (Central US)**, la región permitida con más tamaños de 4 vCPU con cuota (`Standard_D4ds_v4`, `Standard_D4s_v3`, `Standard_E4ds_v4`, entre otros). Todo va en una sola región para evitar costos de transferencia entre regiones.

## 2. Estado del proyecto

| Fase | Entregable | Estado |
| --- | --- | --- |
| 1 | Generación de datos sintéticos y modelo relacional | Completa — [evidencias](docs/evidencias/fase1/README.md) |
| 2 | Infraestructura como código | Completa — [evidencias](docs/evidencias/fase2/README.md) |
| 3 | Pipeline Medallion (Bronze, Silver, Gold) | Completa — [evidencias](docs/evidencias/fase3/README.md) |
| 4 | Orquestación | Completa — [evidencias](docs/evidencias/fase4/README.md) |
| 5 | Gobierno, seguridad y calidad | **No implementada** — ver [alcance de la entrega](docs/alcance_y_uso_de_ia.md) |

El detalle de cambios está en [CHANGELOG.md](CHANGELOG.md). Vista general de las 5 fases: [`docs/arquitectura_5_fases.md`](docs/arquitectura_5_fases.md). Alcance de la entrega y uso de IA: [`docs/alcance_y_uso_de_ia.md`](docs/alcance_y_uso_de_ia.md).

## 3. Arquitectura

![Arquitectura del pipeline de LogiTrack: origen local, Azure SQL, Data Factory, Databricks, Data Lake Medallion, seguridad y observabilidad](docs/img/arquitectura_logitrack.svg)

Cómo leerla (el diagrama es un SVG animado: los puntos recorren Azure SQL, Bronce, Plata y Oro):

- **Origen (Fase 1):** el generador de Python crea los archivos y `load.py` los carga en SQL Server Express local para validar, y en Azure SQL como fuente oficial del pipeline.
- **Orquestación (Fase 4):** Data Factory ejecuta cada día a las 02:00 de Bogotá seis tareas en cadena, con tres reintentos de espera exponencial; Bronce lo copia Data Factory y los demás pasos son jobs serverless de Databricks.
- **Datos (Fase 3):** Bronce guarda Parquet; Plata y Oro son tablas Delta en Unity Catalog; `operaciones` guarda marcas de agua, logs, errores y reportes de calidad.
- **Plataforma (Fase 2):** Terraform crea todos los recursos; Key Vault guarda la clave HMAC que Terraform copia al secret scope de Databricks; Log Analytics alimenta tres alertas por correo y un libro de Azure Monitor.

### Fuente del pipeline: Azure SQL, no el SQL Server local

| Base | Rol | Fases |
| --- | --- | --- |
| SQL Server Express local | Entorno de desarrollo: valida el DDL y la carga sin gastar crédito de Azure | 1 |
| Azure SQL Database `logitrack_source` | **Fuente oficial del pipeline**: simula el sistema transaccional de LogiTrack | 2 en adelante |

- Copiar los datos del SQL Server local a Azure SQL (Fase 2) **no es la ingesta Bronze**: es poner la fuente en la nube. La capa Bronze empieza en Azure SQL y termina en el contenedor `bronze` del Data Lake (Fase 3).
- El enunciado recomienda Azure SQL Database como motor para Azure y deja SQL Server Express como alternativa local.
- Con la fuente en la PC, Data Factory necesitaría un *Self-hosted Integration Runtime* instalado en ella y la PC encendida a las 02:00 para la ejecución diaria. Con Azure SQL usa el Integration Runtime de Azure y su identidad administrada, sin contraseñas.
- Ambas bases usan el mismo DDL (`sql/02_create_tables.sql`) y el mismo script de carga (`load.py`); solo cambia `--destino`.

### Formato y responsable por capa

| Capa | Formato | Escribe | Por qué |
| --- | --- | --- | --- |
| Bronze | Parquet, particionado por fecha de ingesta (`anio=/mes=/dia=`) | Data Factory (actividad Copy) | Copy escribe Parquet de forma nativa; Delta solo con Mapping Data Flows, descartados por costo y mantenimiento. Bronze solo anexa: no necesita `MERGE`. El enunciado acepta Parquet o Delta. Databricks solo lee `bronze` (`infra/roles.tf`) |
| Silver y Gold | Delta Lake en Unity Catalog (`logitrack_<entorno>`) | Databricks | Reconstrucción completa desde la capa anterior con sobrescritura atómica: idempotente sin `MERGE`. Control de esquema y versionado (*time travel*) |
| Operación | JSON y Delta en el contenedor `operaciones` | Data Factory y Databricks | Marcas de agua, logs de ingesta, tabla de errores y reportes de calidad |

## 4. Estructura del repositorio

| Carpeta o archivo | Contenido |
| --- | --- |
| `data-generation/` | Generador de datos sintéticos (`generate.py`), cargador a SQL (`load.py`), `config.yaml` (volúmenes, fechas, semilla) y catálogos en `seeds/` |
| `sql/` | DDL de la base fuente `logitrack_source` (T-SQL) y scripts de verificación y de cambios simulados |
| `infra/` | Código Terraform, scripts de arranque (`bootstrap/`) y README de despliegue |
| `pipelines/` | Bronze (pipeline de Data Factory), Unity Catalog, Silver y Gold (notebooks PySpark y Delta), pruebas de calidad y notebooks de operación; ver [`pipelines/README.md`](pipelines/README.md) |
| `orchestration/` | DAG diario de Data Factory, reintentos con espera exponencial y consultas de alertas y tablero; ver [`orchestration/README.md`](orchestration/README.md) |
| `docs/` | Alcance y uso de IA, diagrama ER, diccionario de datos de la fuente, recursos de Azure, vista de las 5 fases y evidencias por fase; ver [`docs/README.md`](docs/README.md) |
| `tests/` | Pruebas con pytest |
| `.github/workflows/` | CI con GitHub Actions |
| `requirements*.txt`, `pyproject.toml`, `.pre-commit-config.yaml`, `.env.example` | Dependencias, configuración de Ruff y pytest, revisiones previas al commit y plantilla de variables locales |
| `CHANGELOG.md` | Historial de cambios con fecha, autor y descripción |

## 5. Herramientas

| Área | Herramienta | Estado |
| --- | --- | --- |
| Lenguaje | Python 3.11 o superior (desarrollado con 3.14; el CI usa 3.13) | Instalado |
| Entorno | `venv` + `pip` con `requirements.txt` y `requirements-dev.txt` | Definido |
| Generación de datos | numpy, pandas, pyarrow, PyYAML, Faker (`es_CO`), holidays | Definido |
| Motor SQL de la Fase 1 | SQL Server Express, base `logitrack_source`, autenticación de Windows | Instalado |
| Carga a SQL | pyodbc + ODBC Driver 18 for SQL Server; local con autenticación de Windows, Azure con token de Entra ID de Azure CLI | Instalado |
| Calidad de código | Ruff, pytest, pre-commit | Definido |
| Integración continua | GitHub Actions: pre-commit, pytest, `terraform fmt` y `terraform validate`. Solo valida: el tenant institucional no permite una identidad de servicio para desplegar desde GitHub | Activo |
| Secretos | Key Vault en la nube; `.env` local ignorado; gitleaks en pre-commit | Definido |
| IaC | Terraform 1.17 con `azurerm`, `azapi` y `databricks`; estado en Azure Blob con autenticación de Entra ID | Desplegado (Fases 2 a 4) |
| Procesamiento | Azure Databricks Premium con Unity Catalog: jobs serverless para Silver, Gold y pruebas; clúster de nodo único de 4 núcleos solo para desarrollo (cuota regional: 6 vCPU) | Desplegado (Fases 2 a 4) |
| Fuente del pipeline | Azure SQL Database serverless, solo Entra ID, mismo DDL; 2 563 000 filas | Desplegada y cargada (Fase 2) |
| Ingesta Bronze | Data Factory, actividad Copy con identidad administrada, incremental por marca de agua | Desplegada (Fase 3) |
| Orquestación | Azure Data Factory: `pl_maestro_logitrack`, diario a las 02:00 de Bogotá | Desplegada (Fase 4) |
| Monitoreo y alertas | Log Analytics, tres reglas de alerta con Action Group por correo (fallo, resumen y volumen) y libro de Azure Monitor | Desplegado (Fase 4) |
| Calidad de datos | Validaciones propias en PySpark: reglas de Silver (A1 a A11), reporte de calidad por ejecución y 10 pruebas automatizadas (Q1 a Q9) | Implementada (Fase 3) |
| Documentación | Markdown, Mermaid (diagrama ER y flujos) y un SVG animado para la arquitectura | Definido |

### Por qué no hay despliegue continuo (CD)

El CI valida cada push y pull request, pero no despliega. Para que GitHub Actions ejecutara `terraform apply` en Azure necesitaría una identidad de servicio en Entra ID (una entidad de servicio con secreto, o una aplicación con credenciales federadas OIDC), y ambas exigen registrar una aplicación. El tenant institucional del IPN no lo permite: es el mismo bloqueo (`Insufficient privileges to complete the operation`) que descartó Microsoft Fabric y que se repitió al intentar crear grupos de seguridad.

La alternativa de guardar en GitHub las credenciales de una cuenta personal se descartó: sería un secreto de larga duración con permisos amplios sobre la suscripción, justo lo que gitleaks y Key Vault buscan evitar. Por eso el despliegue se hace desde la máquina local con `infra/tf.ps1`, que usa la sesión de `az login`, y el CI deja verificado que el código formatea, valida y pasa las pruebas antes de fusionarse. Con una cuenta que permita registrar aplicaciones, añadir CD sería un job adicional con `azure/login` por OIDC que ejecute `plan` en los pull requests y `apply` al fusionar a `main`.

## 6. Cómo replicar el proyecto

Todos los comandos se ejecutan en PowerShell desde la raíz del repositorio. Los pasos 1 a 3 son locales; del 4 al 9 usan Azure y generan costo, acotado por el presupuesto de USD 10.

**Requisitos**

| Para | Necesitas |
| --- | --- |
| Todo | Windows 10/11, PowerShell 5.1 o 7, Git y Python 3.11 o superior |
| Validación local (pasos 1 a 3) | SQL Server Express con autenticación de Windows, `sqlcmd` y ODBC Driver 18 for SQL Server |
| Azure (pasos 4 a 9) | Suscripción con rol Owner, cuenta de Microsoft Entra ID con MFA, Azure CLI 2.x y Terraform 1.17 o superior |

### Paso 1. Clonar e instalar

```powershell
git clone https://github.com/Johan-Hdz/dataknow-logitrack-pipeline.git
cd dataknow-logitrack-pipeline
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements-dev.txt
pre-commit install
Copy-Item .env.example .env
```

`.env` solo contiene nombres de servidor y base de datos; la conexión local usa autenticación de Windows y no requiere contraseña.

### Paso 2. Generar los datos y ejecutar las pruebas

```powershell
python data-generation/generate.py      # volumen completo, ≈ 35 s, semilla fija
pytest
```

Los archivos quedan en `data-generation/output/` (no se versiona). Detalle en [`data-generation/README.md`](data-generation/README.md). `pytest` no necesita SQL Server ni Azure.

### Paso 3 (opcional). Validar el DDL y la carga en SQL Server Express

```powershell
sqlcmd -S localhost -E -C -i sql\01_create_database.sql
sqlcmd -S localhost -E -C -d logitrack_source -i sql\02_create_tables.sql
python data-generation/load.py
```

Detalle en [`sql/README.md`](sql/README.md). Evidencias de esta validación en [`docs/evidencias/fase1/`](docs/evidencias/fase1/README.md).

### Paso 4. Desplegar la infraestructura en Azure (Fases 2 a 4)

```powershell
az login
.\infra\bootstrap\00_verificar_suscripcion.ps1
.\infra\bootstrap\01_crear_backend.ps1
Copy-Item infra\envs\dev.tfvars.example infra\envs\dev.tfvars
```

- `01_crear_backend.ps1` crea la cuenta del estado remoto y regenera `infra/envs/dev.backend.hcl` y `prod.backend.hcl` con el nombre de tu cuenta.
- En `dev.tfvars` completa `correo_alertas`, `sql_admin_entra_login` (tu usuario de Entra ID) y `sql_ips_permitidas` (tu IP pública).

```powershell
.\infra\tf.ps1 dev validate
.\infra\tf.ps1 dev plan
.\infra\tf.ps1 dev apply
```

Revisa el plan antes de aplicar. Terraform crea el Data Lake, Key Vault, Azure SQL, Data Factory, Databricks con Unity Catalog, los notebooks, los jobs, los pipelines, el disparador diario y las alertas.

Unity Catalog exige haber entrado una vez al workspace de Databricks. En una suscripción nueva, pon `unity_catalog_habilitado = false` en `dev.tfvars` para el primer `apply`, abre la URL que devuelve `terraform -chdir=infra output -raw databricks_url`, vuelve a poner `true` y aplica otra vez (ver el paso 9 de [`infra/README.md`](infra/README.md)).

### Paso 5. Dar a Data Factory permiso de lectura sobre la base

```powershell
terraform -chdir=infra output -raw sql_permisos_data_factory
```

Ejecuta ese T-SQL en el portal de Azure: base `logitrack_source` → **Editor de consultas** → autenticación de Microsoft Entra. Detalle en el paso 5 de [`infra/README.md`](infra/README.md).

### Paso 6. Cargar la fuente en Azure SQL

```powershell
$env:AZURE_SQL_SERVER = terraform -chdir=infra output -raw sql_servidor_fqdn
python data-generation/load.py --destino azure --crear-tablas
```

Carga las 7 tablas (2 563 000 filas, unos 10 minutos) con tu token de Entra ID, sin contraseña. Requiere haber generado los datos en el paso 2 y que tu IP esté en `sql_ips_permitidas`.

### Paso 7. Ejecutar el pipeline completo

En Data Factory Studio abre `pl_maestro_logitrack` → **Agregar desencadenador** → **Desencadenar ahora**. La primera ejecución es la carga inicial: Bronze copia las 7 tablas completas, y después corren la validación de volumen, Silver, Gold, las pruebas de calidad y el resumen. Si todo sale bien, las seis tareas terminan en verde y llega el correo de resumen. Desde entonces el disparador `tr_diario_0200_bogota` lo ejecuta a diario a las 02:00 de Bogotá (`disparador_activo = false` lo detiene).

Los resultados quedan en el catálogo `logitrack_dev` de Databricks (esquemas `silver`, `gold` y `operaciones`) y en los contenedores del Data Lake. Detalle de tareas, reintentos y pruebas de fallo en [`orchestration/README.md`](orchestration/README.md).

### Paso 8. Comprobar la carga incremental y la idempotencia

1. Ejecuta [`sql/05_simulate_changes.sql`](sql/05_simulate_changes.sql) en el Editor de consultas de Azure SQL (como administrador de Entra ID).
2. Desencadena de nuevo `pl_maestro_logitrack`: Bronze copia solo las filas nuevas o modificadas (1 300 de `TMS_ENVIOS` y 5 de `OPE_CONDUCTORES`).
3. Desencadénalo otra vez sin cambios en la fuente: las 7 tablas quedan en `SIN_CAMBIOS` con 0 filas y las marcas de agua no se mueven.

Resultados esperados con capturas en [`docs/evidencias/fase3/`](docs/evidencias/fase3/README.md).

### Paso 9. Borrar los recursos

```powershell
.\infra\tf.ps1 dev destroy
```

Pide confirmación escrita. El backend (`rg-dataknow-bootstrap`) no lo borra Terraform; los pasos están en [`infra/README.md`](infra/README.md#costos-y-limpieza).

## 7. Supuestos principales

| ID | Supuesto |
| --- | --- |
| S-01 | `fec_modificacion` es una columna técnica de la fuente y sirve de marca de agua incremental |
| S-02 | Las tablas de hechos de la fuente no declaran llaves foráneas; los huérfanos inyectados se detectan en Silver |
| S-03 | Escala ≈ 1/8 de la operación real: 2,0 M de envíos, ≈ 4 400 por día regular y ≈ 10 900 en pico (medido con la semilla 42) |
| S-04 | Ventana de datos del 2025-12-01 al 2026-11-30, cargada completa en la fuente. La carga incremental se prueba con cambios simulados en Azure SQL (filas nuevas y actualizadas con `fec_modificacion` reciente) |
| S-05 | Timestamps de negocio y programación en `America/Bogota` (UTC−5) |
| S-06 | Los catálogos (causas de fallo, vehículos, tipos de novedad, segmentos) son seeds versionados |
| S-07 | `GPS_RUTAS` tiene una ruta por conductor y día; se une a los envíos por conductor y fecha del primer intento |
| S-08 | Un envío tiene como máximo 2 intentos y un solo conductor |
| S-09 | Un envío tiene como máximo una calificación |
| S-10 | Los valores monetarios están en pesos colombianos (COP) |

Las reglas de negocio adoptadas (R1 a R13) y las anomalías intencionales (A1 a A11) se documentan en [`pipelines/gold/README.md`](pipelines/gold/README.md) (reglas) y [`pipelines/silver/README.md`](pipelines/silver/README.md) (anomalías).

## 8. Seguridad del repositorio

- Ninguna credencial, token o contraseña en el código ni en el historial; gitleaks se ejecuta en cada commit.
- `terraform.tfstate`, `.terraform/`, `.env` y `*.tfvars` con valores están en `.gitignore`; solo se versionan `*.tfvars.example`.
- Los datos generados no se versionan; se reproducen con la semilla fija.

## 9. Convenciones

- Commits: [Conventional Commits](https://www.conventionalcommits.org/es/v1.0.0/) en español (`feat`, `fix`, `docs`, `chore`, `infra`, `ci`, `test`).
- Ramas: `main` estable y ramas cortas por tema (`feat/...`, `docs/...`).
- CHANGELOG: formato [Keep a Changelog](https://keepachangelog.com/es-ES/1.1.0/).
- Recursos de Azure: `<tipo>-dataknow-<entorno>-cus` con entornos `dev` y `prod`; las cuentas de almacenamiento sin guiones (`stdataknowdevcus` + sufijo).

## 10. Autor

Joahan Hernández Granados — [GitHub](https://github.com/Johan-Hdz)

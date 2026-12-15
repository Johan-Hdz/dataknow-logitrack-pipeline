# DataKnow · LogiTrack — End-to-End Data Pipeline

Prueba técnica para el perfil **Ingeniero de Datos** (DataKnow). Pipeline de datos end-to-end con arquitectura Medallion (Bronze, Silver, Gold) sobre Microsoft Azure.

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
| 4 | Orquestación | En curso — [diseño](orchestration/README.md) |
| 5 | Gobierno, seguridad y calidad | Pendiente |

El detalle de cambios está en [CHANGELOG.md](CHANGELOG.md).

## 3. Arquitectura

```mermaid
flowchart LR
    GEN["Generador Python<br/>(semilla fija, config.yaml)"] --> FILES["CSV · JSON Lines · Parquet"]
    FILES -->|"load.py --destino local<br/>(Fase 1: validación)"| LOCAL[("SQL Server Express<br/>local")]
    FILES -->|"load.py --destino azure<br/>(Fase 2: carga de la fuente)"| SRC[("Fuente del pipeline<br/>Azure SQL Database<br/>logitrack_source")]
    SRC -->|"Copy de Data Factory<br/>incremental por fec_modificacion"| BRZ["Bronze<br/>ADLS Gen2 · Parquet"]
    BRZ -->|"Unity Catalog<br/>(solo lectura)"| SLV["Silver<br/>Delta · limpieza, HMAC, calidad"]
    SLV --> GLD["Gold<br/>Delta · modelo estrella y KPIs"]
    ADF["Azure Data Factory<br/>diario 02:00 America/Bogota"] -. orquesta .-> BRZ & SLV & GLD
    DBX["Azure Databricks<br/>jobs serverless"] -. procesa .-> SLV & GLD
    OPS["operaciones<br/>errores · calidad · logs"] -. registra .- BRZ & SLV & GLD
    KV["Key Vault"] -. secretos .-> ADF & DBX
    MON["Log Analytics + Action Group"] -. alertas .-> ADF
```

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
| `data-generation/` | Generador de datos sintéticos y `config.yaml` (volúmenes, fechas, semilla) |
| `sql/` | DDL de la base fuente `logitrack_source` (T-SQL) |
| `infra/` | Código Terraform y README de despliegue |
| `pipelines/` | Bronze (pipeline de Data Factory), Unity Catalog, Silver y Gold (notebooks PySpark y Delta), pruebas de calidad y notebooks de operación; ver [`pipelines/README.md`](pipelines/README.md) |
| `orchestration/` | DAG diario de Data Factory, reintentos con espera exponencial y consultas de alertas y tablero; ver [`orchestration/README.md`](orchestration/README.md) |
| `docs/` | Diagrama ER, arquitectura, catálogo de datos, linaje y evidencias |
| `tests/` | Pruebas con pytest |
| `.github/workflows/` | CI con GitHub Actions |
| `CHANGELOG.md` | Historial de cambios con fecha, autor y descripción |

## 5. Herramientas

| Área | Herramienta | Estado |
| --- | --- | --- |
| Lenguaje | Python 3.11 o superior (desarrollado con 3.14) | Instalado |
| Entorno | `venv` + `pip` con `requirements.txt` y `requirements-dev.txt` | Definido |
| Generación de datos | numpy, pandas, pyarrow, PyYAML, Faker (`es_CO`) | Definido |
| Motor SQL de la Fase 1 | SQL Server Express, base `logitrack_source`, autenticación de Windows | Instalado |
| Carga a SQL | pyodbc + ODBC Driver 18 for SQL Server; local con autenticación de Windows, Azure con token de Entra ID de Azure CLI | Instalado |
| Calidad de código | Ruff, pytest, pre-commit | Definido |
| Secretos | Key Vault en la nube; `.env` local ignorado; gitleaks en pre-commit | Definido |
| IaC | Terraform + `azurerm`, estado en Azure Blob con autenticación de Entra ID | Desplegado (Fase 2) |
| Procesamiento | Azure Databricks Premium con Unity Catalog: jobs serverless para Silver, Gold y pruebas; clúster de nodo único de 4 núcleos solo para desarrollo (cuota regional: 6 vCPU) | Desplegado (Fases 2 a 4) |
| Fuente del pipeline | Azure SQL Database serverless, solo Entra ID, mismo DDL; 2 563 000 filas | Desplegada y cargada (Fase 2) |
| Ingesta Bronze | Data Factory, actividad Copy con identidad administrada, incremental por marca de agua | Fase 3 (completa) |
| Orquestación | Azure Data Factory: `pl_maestro_logitrack`, diario a las 02:00 de Bogotá | Fase 4 |
| Monitoreo y alertas | Log Analytics, tres reglas de alerta con Action Group por correo (fallo, resumen y volumen) y libro de Azure Monitor | Fase 4 |
| Calidad de datos | Validaciones propias en PySpark: reglas de Silver (A1 a A11), reporte de calidad por ejecución y 10 pruebas automatizadas (Q1 a Q9) | Fase 3 (completa) |
| Documentación | Markdown y Mermaid (ER, arquitectura, flujo) | Definido |

## 6. Puesta en marcha local

Requisitos: Windows 10/11, Python 3.11+, Git, SQL Server Express con autenticación de Windows y ODBC Driver 18 for SQL Server.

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

`.env` solo contiene nombres de servidor y base de datos; la conexión usa autenticación de Windows y no requiere contraseña.

Generar los datos sintéticos (≈ 35 s, semilla fija; detalle en [`data-generation/README.md`](data-generation/README.md)):

```powershell
python data-generation/generate.py
pytest
```

Validación local opcional (Fase 1, SQL Server Express; detalle en [`sql/README.md`](sql/README.md) y [`data-generation/README.md`](data-generation/README.md)):

```powershell
sqlcmd -S localhost -E -C -i sql\01_create_database.sql
sqlcmd -S localhost -E -C -d logitrack_source -i sql\02_create_tables.sql
python data-generation/load.py
```

Cargar la fuente del pipeline en Azure SQL (requiere la infraestructura de la Fase 2; detalle en los pasos 5 y 6 de [`infra/README.md`](infra/README.md)):

```powershell
$env:AZURE_SQL_SERVER = terraform -chdir=infra output -raw sql_servidor_fqdn
python data-generation/load.py --destino azure --crear-tablas
```

## 7. Supuestos principales

| ID | Supuesto |
| --- | --- |
| S-01 | `fec_modificacion` es una columna técnica de la fuente y sirve de marca de agua incremental |
| S-02 | Las tablas de hechos de la fuente no declaran llaves foráneas; los huérfanos inyectados se detectan en Silver |
| S-03 | Escala ≈ 1/8 de la operación real: 2,0 M de envíos, ≈ 4 300 por día regular y ≈ 11 000 en pico |
| S-04 | Ventana de datos del 2025-12-01 al 2026-11-30, cargada completa en la fuente. La carga incremental se prueba con cambios simulados en Azure SQL (filas nuevas y actualizadas con `fec_modificacion` reciente) |
| S-05 | Timestamps de negocio y programación en `America/Bogota` (UTC−5) |
| S-06 | Los catálogos (causas de fallo, vehículos, tipos de novedad, segmentos) son seeds versionados |
| S-07 | `GPS_RUTAS` tiene una ruta por conductor y día; se une a los envíos por conductor y fecha del primer intento |
| S-08 | Un envío tiene como máximo 2 intentos y un solo conductor |
| S-09 | Un envío tiene como máximo una calificación |
| S-10 | Los valores monetarios están en pesos colombianos (COP) |

Las reglas de negocio adoptadas (R1 a R13) y las anomalías intencionales (A1 a A11) se documentan en `docs/` durante la Fase 1.

## 8. Seguridad del repositorio

- Ninguna credencial, token o contraseña en el código ni en el historial; gitleaks se ejecuta en cada commit.
- `terraform.tfstate`, `.terraform/`, `.env` y `*.tfvars` con valores están en `.gitignore`; solo se versionan `*.tfvars.example`.
- Los datos generados no se versionan; se reproducen con la semilla fija.

## 9. Convenciones

- Commits: [Conventional Commits](https://www.conventionalcommits.org/es/v1.0.0/) en español (`feat`, `fix`, `docs`, `chore`, `infra`, `test`).
- Ramas: `main` estable y ramas cortas por tema (`feat/...`, `docs/...`).
- CHANGELOG: formato [Keep a Changelog](https://keepachangelog.com/es-ES/1.1.0/).
- Recursos de Azure: `<tipo>-dataknow-<entorno>-cus` con entornos `dev` y `prod`; las cuentas de almacenamiento sin guiones (`stdataknowdevcus` + sufijo).

## 10. Autor

Joahan Hernández Granados — [GitHub](https://github.com/Johan-Hdz)

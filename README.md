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
| 3 | Pipeline Medallion (Bronze, Silver, Gold) | Pendiente |
| 4 | Orquestación | Pendiente |
| 5 | Gobierno, seguridad y calidad | Pendiente |

El detalle de cambios está en [CHANGELOG.md](CHANGELOG.md).

## 3. Arquitectura objetivo

```mermaid
flowchart LR
    GEN["Generador Python<br/>(semilla fija, config.yaml)"] --> FILES["CSV · JSON Lines · Parquet"]
    FILES --> SRC[("Fuente SQL<br/>SQL Server Express (local)<br/>Azure SQL Database (nube)")]
    SRC --> BRZ["Bronze<br/>ADLS Gen2 · Delta"]
    BRZ --> SLV["Silver<br/>limpieza, HMAC, calidad"]
    SLV --> GLD["Gold<br/>modelo estrella y KPIs"]
    ADF["Azure Data Factory<br/>diario 02:00 America/Bogota"] -. orquesta .-> BRZ & SLV & GLD
    DBX["Azure Databricks<br/>Job Cluster nodo único"] -. procesa .-> BRZ & SLV & GLD
    KV["Key Vault"] -. secretos .-> DBX
    MON["Log Analytics + Action Group"] -. alertas .-> ADF
```

Los servicios marcados como provisionales en la sección 5 se confirman al inicio de la Fase 2.

## 4. Estructura del repositorio

| Carpeta o archivo | Contenido |
| --- | --- |
| `data-generation/` | Generador de datos sintéticos y `config.yaml` (volúmenes, fechas, semilla) |
| `sql/` | DDL de la base fuente `logitrack_source` (T-SQL) |
| `infra/` | Código Terraform y README de despliegue |
| `pipelines/` | Transformaciones Bronze, Silver y Gold (PySpark y Delta) |
| `orchestration/` | Definición del pipeline del orquestador |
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
| Carga a SQL | pyodbc + ODBC Driver 18 for SQL Server | Instalado |
| Calidad de código | Ruff, pytest, pre-commit | Definido |
| Secretos | Key Vault en la nube; `.env` local ignorado; gitleaks en pre-commit | Definido |
| IaC | Terraform + `azurerm`, estado en Azure Blob con autenticación de Entra ID | Fase 2 |
| Procesamiento | Azure Databricks, Job Cluster de nodo único de 4 núcleos (cuota regional: 6 vCPU) | Provisional |
| Fuente en la nube | Azure SQL Database con el mismo DDL | Provisional |
| Orquestación | Azure Data Factory | Provisional |
| Monitoreo y alertas | Log Analytics Workspace, reglas de alerta y Action Group por correo | Fase 4 |
| Calidad de datos | Validaciones propias en PySpark con reglas en YAML | Fase 3 |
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

Crear la base fuente y cargar los datos (SQL Server Express local; detalle en [`sql/README.md`](sql/README.md) y [`data-generation/README.md`](data-generation/README.md)):

```powershell
sqlcmd -S localhost -E -C -i sql\01_create_database.sql
sqlcmd -S localhost -E -C -d logitrack_source -i sql\02_create_tables.sql
python data-generation/load.py
```

## 7. Supuestos principales

| ID | Supuesto |
| --- | --- |
| S-01 | `fec_modificacion` es una columna técnica de la fuente y sirve de marca de agua incremental |
| S-02 | Las tablas de hechos de la fuente no declaran llaves foráneas; los huérfanos inyectados se detectan en Silver |
| S-03 | Escala ≈ 1/8 de la operación real: 2,0 M de envíos, ≈ 4 300 por día regular y ≈ 11 000 en pico |
| S-04 | Ventana de datos del 2025-12-01 al 2026-11-30; la última semana se reserva para cargas incrementales |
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

# Visión general: el pipeline en 5 fases

Vista abstracta de lo construido: qué hace cada fase, qué herramientas usa, cómo viajan los datos entre ellas y qué se aprendió. El detalle de cada fase está en su carpeta y en [`evidencias/`](evidencias/).

## Flujo de datos y herramientas

![Flujo de datos y herramientas del pipeline LogiTrack en las 5 fases](img/flujo_datos_5_fases.png)

- **Azul:** datos y tablas. **Gris:** herramientas y servicios. **Punteado:** no implementado.
- La línea punteada "ejecuta jobs" indica que Data Factory lanza los jobs de Databricks que construyen Silver y Gold.
- Versión editable del diagrama: [`img/flujo_datos_5_fases.svg`](img/flujo_datos_5_fases.svg).

## Las fases en detalle

![Tarjetas de las 5 fases: función, herramientas y lo aprendido en cada una](img/tarjetas_5_fases.png)

<details>
<summary>Versión en texto de las tarjetas</summary>

### Fase 1 · Datos y modelo relacional (entregada)

> **Función: origen.** Simula el sistema transaccional de la empresa. Es de donde nacen los datos que el resto del pipeline va a mover.

Genera 2,56 M de filas sintéticas con semilla fija (CSV, JSON Lines y Parquet), con nulos y anomalías intencionales, y las carga en 7 tablas relacionales.

- **Herramientas:** Python, pandas, numpy, pyarrow, Faker, PyYAML, SQL Server Express, T-SQL, pyodbc, pytest, Mermaid (diagrama ER).
- **Lo que aprendí:**
  - Todo pipeline parte de una fuente transaccional; aquí es una base relacional con 7 tablas y sus llaves.
  - Los datos de prueba deben ser reproducibles (semilla fija) y realistas, con nulos, duplicados y fechas inválidas, porque así llegan los datos reales.
  - Parquet guarda los datos por columnas, y por eso conviene más que CSV para analítica.

*Entrega a la Fase 2: DDL y datos listos para subir a la nube.*

### Fase 2 · Infraestructura como código (entregada)

> **Función: cimientos.** Construye el terreno donde vive todo lo demás, de forma repetible y sin pasos manuales.

Terraform crea en Azure el Data Lake (bronze, silver, gold, operaciones), la fuente en Azure SQL, Key Vault, Data Factory, Databricks con Unity Catalog y el monitoreo. Dos entornos: dev y prod.

- **Herramientas:** Terraform, Azure CLI, GitHub Actions.
- **Servicios de Azure:** ADLS Gen2, Azure SQL Database, Key Vault, Data Factory, Databricks, Unity Catalog, Log Analytics, Action Group, Azure Blob (estado de Terraform).
- **Lo que aprendí:**
  - La infraestructura como código describe la nube en archivos versionados: se repite igual en dev y prod.
  - El estado de Terraform guarda lo que ya existe y vive en un almacenamiento remoto, nunca en Git.
  - Los secretos se guardan en Key Vault y los servicios se autentican con identidades administradas, con el mínimo de permisos.

*Entrega a la Fase 3: recursos y fuente de datos listos en Azure.*

### Fase 3 · Pipeline Medallion (entregada)

> **Función: transformación.** Convierte datos crudos en datos confiables y listos para el negocio, mejorando su calidad capa por capa.

Bronze copia la fuente en modo incremental a Parquet. Silver limpia, deduplica, seudonimiza datos personales y registra errores y calidad. Gold construye dimensiones, hechos, agregaciones y KPIs.

- **Herramientas:** PySpark, Delta Lake, Parquet.
- **Servicios de Azure:** Data Factory (actividad Copy), Databricks, Unity Catalog, Key Vault (clave HMAC).
- **Lo que aprendí:**
  - Bronze solo copia: Data Factory trajo de Azure SQL únicamente las filas con fecha de modificación nueva (2 563 000 en la carga inicial, 1 305 en la incremental) y una segunda ejecución sin cambios trajo 0.
  - Silver limpia: elimina duplicados exactos, aplica una regla de nulos por columna, manda a una tabla de errores los registros con llaves inexistentes y reemplaza los datos personales por un HMAC.
  - Gold le da forma de negocio: 4 dimensiones, 5 hechos, 5 agregaciones y una tabla de KPIs. Se reconstruye completa con sobrescritura atómica, así que repetirla no duplica datos.
  - Las pruebas de calidad atrapan errores propios: la prueba Q1 detectó que unir catálogos con variantes en mayúsculas multiplicaba filas en Silver.
  - Las tres capas viven en un solo Data Lake y Databricks procesa Silver y Gold como tablas Delta con Unity Catalog: ese patrón es un data lakehouse.

*Entrega a la Fase 4: notebooks y pipelines listos para automatizar.*

### Fase 4 · Orquestación (entregada)

> **Función: automatización.** Hace que el pipeline corra solo, en orden, se recupere de fallos y avise cuando algo pasa.

El pipeline maestro encadena Bronze, validación de volumen, Silver, Gold, pruebas y resumen. Corre a diario a las 02:00 (Bogotá), reintenta con espera exponencial y avisa por correo.

- **Herramientas:** KQL.
- **Servicios de Azure:** Data Factory (pipelines), Databricks Jobs (serverless), Azure Monitor, Log Analytics, Action Group.
- **Lo que aprendí:**
  - Orquestar es ordenar tareas con dependencias: Silver solo arranca si Bronze terminó bien.
  - Orquestar y procesar son trabajos distintos: Data Factory dirige, Databricks transforma.
  - Un reintento con espera exponencial da tiempo a que un fallo temporal se resuelva.
  - Un pipeline en producción necesita alertas de fallo, un resumen diario y aviso si el volumen de datos cambia de forma rara.

*Entrega a la Fase 5: operación diaria lista para gobernar.*

### Fase 5 · Gobierno, seguridad y calidad (no implementada)

> **Función: control.** Define quién puede ver qué, deja rastro de cada acceso y documenta qué significa cada dato.

Pide roles diferenciados, demostración de acceso denegado, catálogo de datos y auditoría de accesos. Ya cubierto en fases previas: secretos en Key Vault, datos personales con HMAC, mínimo privilegio y alertas.

- **Por aprender:** roles y permisos por identidad, catálogo de datos y auditoría de accesos.

</details>

| Fase | Qué contiene | Estado |
| --- | --- | --- |
| 1 | Generación de datos sintéticos, DDL, diagrama ER y carga en SQL | Entregada |
| 2 | Infraestructura como código con Terraform en Azure | Entregada |
| 3 | Bronze, Silver y Gold con calidad, errores e idempotencia | Entregada |
| 4 | Orquestación con Data Factory, reintentos y alertas | Entregada |
| 5 | Gobierno, seguridad y calidad | **No implementada** (ver [`alcance_y_uso_de_ia.md`](alcance_y_uso_de_ia.md)) |

# sql

DDL en T-SQL de la base fuente `logitrack_source`. El detalle de cada columna y las decisiones de diseño están en [`docs/diccionario_fuente.md`](../docs/diccionario_fuente.md).

| Script | Qué hace | Dónde se ejecuta |
| --- | --- | --- |
| `01_create_database.sql` | Crea la base `logitrack_source` en modelo de recuperación SIMPLE | Solo local (SQL Server Express); en Azure la crea Terraform |
| `02_create_tables.sql` | Elimina y vuelve a crear las 7 tablas fuente con sus índices | Local y Azure SQL Database |
| `03_verify_load.sql` | Evidencia de la carga: `COUNT(*)` por tabla contra el mínimo, cobertura de 12 meses y anomalías presentes | Local y Azure SQL Database |
| `04_verify_source_bronze.sql` | Paso 3.2: identidad de Data Factory con solo `db_datareader` y, por tabla, filas, rango de `fec_modificacion`, marcas en el futuro e índice sobre la marca de agua | Azure SQL Database (solo lectura) |
| `05_simulate_changes.sql` | Paso 3.6: simula un lote de operación (300 envíos entregados, 1 000 envíos nuevos y 5 conductores actualizados) para probar la ingesta incremental | Azure SQL Database (escribe; administrador de Entra ID) |

## Ejecución local

Desde la raíz del repositorio, con autenticación de Windows (`-E`) y confiando en el certificado local (`-C`):

```powershell
sqlcmd -S localhost -E -C -i sql\01_create_database.sql
sqlcmd -S localhost -E -C -d logitrack_source -i sql\02_create_tables.sql
```

Alternativa: abrir cada script en SSMS y ejecutarlo; el segundo con `logitrack_source` seleccionada como base activa.

El resultado esperado del segundo script es la lista de las 7 tablas con 0 filas.

## Ejecución en Azure SQL Database

La base la crea Terraform (`infra/sql.tf`) y solo acepta Entra ID. `load.py` crea las tablas y carga los datos con un token de la sesión de Azure CLI, sin `sqlcmd` ni contraseñas:

```powershell
$env:AZURE_SQL_SERVER = terraform -chdir=infra output -raw sql_servidor_fqdn
python data-generation/load.py --destino azure --crear-tablas
```

`03_verify_load.sql`, `04_verify_source_bronze.sql` y `05_simulate_changes.sql` se ejecutan en el **Editor de consultas** del portal (base `logitrack_source` → Editor de consultas → autenticación de Microsoft Entra).

# tests

Pruebas con pytest. Se ejecutan desde la raíz del repositorio:

```powershell
pytest
```

| Archivo | Qué prueba |
| --- | --- |
| `conftest.py` | Fixtures compartidas: importa los scripts de `data-generation/` y genera una muestra al 1 % una sola vez por sesión |
| `test_generate.py` | Reproducibilidad con la semilla, formatos, volúmenes, integridad referencial, nulos, anomalías y tasa de fallo |
| `test_load.py` | Que cada archivo generado cabe en el DDL de `sql/02_create_tables.sql` (columnas, NOT NULL, longitudes, rangos) y la conversión de tipos del script de carga, sin necesitar SQL Server |
| `test_pipeline_bronze.py` | Que el JSON de Bronze coincide con su generador, cubre las 7 tablas y tiene dependencias válidas |
| `test_orquestacion.py` | Dependencias del DAG, reintentos con espera exponencial, tiempos máximos y datos que leen las alertas |

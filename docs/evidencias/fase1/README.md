# Evidencias — Fase 1: generación de datos y modelo relacional

Carga de los datos sintéticos en la base fuente `logitrack_source` (SQL Server Express local), ejecutada el 2026-12-13 con la semilla 42.

## Entregables y dónde están

| Entregable del enunciado | Ubicación | Evidencia |
| --- | --- | --- |
| Script de generación con semilla fija y parámetros configurables | [`data-generation/generate.py`](../../../data-generation/generate.py) y [`config.yaml`](../../../data-generation/config.yaml) | Prueba de reproducibilidad en `tests/test_generate.py` (captura 5) |
| Script de carga en la base relacional | [`data-generation/load.py`](../../../data-generation/load.py) y DDL en [`sql/`](../../../sql/README.md) | Captura 1 |
| Diagrama ER de todas las tablas en `/docs` | [`docs/diagrama_er.md`](../../diagrama_er.md) | Imagen `docs/img/diagrama_er.png` |
| Evidencia de carga con `SELECT COUNT(*)` por tabla | [`sql/03_verify_load.sql`](../../../sql/03_verify_load.sql) | Captura 2 y [`verificacion_carga.txt`](verificacion_carga.txt) |

## 1. Carga con Python: filas leídas contra filas en la base

Las 7 tablas en `OK`: lo leído de cada archivo coincide con `COUNT_BIG(*)` en SQL Server. Tiempo total: 115 s.

![Resultado de load.py](01_carga_python.png)

## 2. `SELECT COUNT(*)` por tabla contra el volumen mínimo

Todas las tablas cumplen el mínimo del enunciado. `TMS_ENVIOS` tiene 12 000 filas más que el mínimo: son los duplicados exactos (A1) y los reprocesos (A2) inyectados a propósito.

![Conteo por tabla](02_conteo_por_tabla.png)

| Tabla | Filas | Mínimo exigido | Estado |
| --- | ---: | ---: | --- |
| GEO_ZONAS | 300 | 300 | CUMPLE |
| CLI_REMITENTES | 200 | 200 | CUMPLE |
| OPE_CONDUCTORES | 500 | 500 | CUMPLE |
| TMS_ENVIOS | 2 012 000 | 2 000 000 | CUMPLE |
| GPS_RUTAS | 100 000 | 100 000 | CUMPLE |
| CAL_DESTINATARIOS | 300 000 | 300 000 | CUMPLE |
| DIR_NOVEDADES | 150 000 | 150 000 | CUMPLE |
| **Total** | **2 563 000** | **2 551 000** | **CUMPLE** |

## 3. Cobertura temporal

12 meses completos de envíos dentro de la ventana 2025-12-01 a 2026-11-30. Las fechas mínima (2015) y máxima (2028) corresponden a las 2 000 filas con fechas fuera de rango inyectadas a propósito (A4).

![Cobertura temporal](03_cobertura_y_anomalias.png)

## 4. Anomalías intencionales presentes en la fuente

Resultado del tercer bloque de `sql/03_verify_load.sql` ([texto completo](verificacion_carga.txt)). Coinciden con el manifiesto del generador; Silver deberá detectarlas en la Fase 3.

| Anomalía | Filas |
| --- | ---: |
| A1 duplicados exactos en `TMS_ENVIOS` | 10 000 |
| A1 + A2 `id_envio` repetido | 12 000 |
| A3 entrega antes de la recepción | 4 000 |
| A4 fecha de recepción fuera de la ventana | 2 000 |
| A5 conductor inexistente en `TMS_ENVIOS` | 1 000 |
| A5 envío inexistente en `CAL_DESTINATARIOS` | 600 |
| A7 SLA con texto no numérico | 20 |
| A8 puntaje fuera de 1 a 5 | 1 500 |
| A9 ruta con fin antes del inicio o km = 0 | 300 |
| A10 Entregado sin fecha de entrega | 2 000 |

## 5. Tablas creadas en SQL Server

![Tablas en SSMS](04_tablas_ssms.png)

## 6. Pruebas automatizadas

28 pruebas en verde con Python 3.14.3: reproducibilidad con la semilla, formatos, volúmenes, integridad referencial, nulos, anomalías y compatibilidad de cada archivo con el DDL.

![pytest](05_pytest.png)

## Cómo reproducirlo

```powershell
sqlcmd -S localhost -E -C -i sql\01_create_database.sql
sqlcmd -S localhost -E -C -d logitrack_source -i sql\02_create_tables.sql
python data-generation/generate.py
python data-generation/load.py
sqlcmd -S localhost -E -C -d logitrack_source -i sql\03_verify_load.sql -o docs\evidencias\fase1\verificacion_carga.txt -W -s "|"
pytest
```

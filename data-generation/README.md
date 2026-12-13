# data-generation

Generador de datos sintéticos de la Fase 1 para las 7 tablas fuente de LogiTrack.

| Archivo | Propósito |
| --- | --- |
| `config.yaml` | Parámetros centralizados: volumen por tabla, rango de fechas, semilla y probabilidades |
| `generate.py` | Genera los datos con semilla fija y escribe CSV, JSON Lines y Parquet en `output/` |
| `seeds/` | Catálogos versionados (ciudades, causas de fallo, vehículos, tipos de novedad) |

`output/` no se versiona: los datos se reproducen con la semilla fija.

Estado: en construcción (Sprint 2).

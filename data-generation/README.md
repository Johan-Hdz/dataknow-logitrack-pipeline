# data-generation

Generador de datos sintéticos de la Fase 1 para las 7 tablas fuente de LogiTrack.

| Archivo | Propósito |
| --- | --- |
| `config.yaml` | Parámetros centralizados: semilla, ventana de fechas, volumen por tabla, distribuciones, nulos, anomalías y formatos de salida |
| `seeds/` | Catálogos de referencia versionados (ver [`seeds/README.md`](seeds/README.md)) |
| `generate.py` | Genera los datos con semilla fija y escribe CSV, JSON Lines y Parquet en `output/` (paso 1.4) |

`output/` no se versiona: los datos se reproducen con la semilla fija.

## Cómo cambiar la generación

Todo parámetro se cambia en `config.yaml`, nunca en el código. Ejemplos:

- Más volumen: `volumenes.TMS_ENVIOS`.
- Otra tasa de fallo: `envios.prob_fallo_intento1` y `envios.prob_exito_intento2` (no entregados ≈ fallo1 × (1 − éxito2)).
- Otra semilla: `semilla` (misma semilla = mismos datos).

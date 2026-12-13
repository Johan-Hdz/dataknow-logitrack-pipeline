# data-generation

Generador de datos sintéticos de la Fase 1 para las 7 tablas fuente de LogiTrack.

| Archivo | Propósito |
| --- | --- |
| `config.yaml` | Parámetros centralizados: semilla, ventana de fechas, volumen por tabla, distribuciones, señales, nulos, anomalías y formatos de salida |
| `seeds/` | Catálogos de referencia versionados (ver [`seeds/README.md`](seeds/README.md)) |
| `generate.py` | Genera los datos con semilla fija y los escribe en `output/` |
| `load.py` | Carga los archivos de `output/` en la base fuente `logitrack_source` |

## Ejecución

Desde la raíz del repositorio, con el entorno virtual activo:

```powershell
python data-generation/generate.py                 # volumen completo, ≈ 35 s
python data-generation/generate.py --escala 0.01   # muestra al 1 % de las tablas de hechos
```

| Opción | Uso |
| --- | --- |
| `--config` | Otro archivo de configuración (por defecto `data-generation/config.yaml`) |
| `--salida` | Otro directorio de salida (por defecto `data-generation/output/`) |
| `--escala` | Factor sobre el volumen de las tablas de hechos; las dimensiones no cambian |

Misma semilla y misma configuración producen archivos idénticos byte a byte (`tests/test_generate.py` lo comprueba).

## Salida

| Tabla | Formato | Filas | Por qué ese formato |
| --- | --- | --- | --- |
| `GEO_ZONAS` | CSV | 300 | Maestro pequeño, típico de exportaciones de sistemas legados |
| `CLI_REMITENTES` | CSV | 200 | Ídem |
| `OPE_CONDUCTORES` | CSV | 500 | Ídem |
| `TMS_ENVIOS` | CSV | 2 012 000 | Extracción masiva del TMS; incluye 12 000 filas de anomalías A1 y A2 |
| `GPS_RUTAS` | Parquet | 100 000 | Telemetría numérica: formato columnar y tipado |
| `CAL_DESTINATARIOS` | JSON Lines | 300 000 | Texto libre de una API de encuestas |
| `DIR_NOVEDADES` | JSON Lines | 150 000 | Texto libre de la mesa de servicio |
| `_manifiesto.json` | JSON | — | Semilla, filas por tabla y los IDs afectados por cada anomalía |

`output/` no se versiona: los datos se reproducen con la semilla fija. El manifiesto permite comprobar después que Silver detecta exactamente las anomalías inyectadas.

## Cómo se generan los datos

El orden importa porque cada tabla depende de las anteriores:

1. **Dimensiones.** Zonas repartidas por ciudad según su peso; tráfico mayor en ciudades grandes y zonas comerciales. Remitentes con participación tipo Pareto (pocos concentran el volumen). Conductores con una habilidad latente que influye en fallos, desvíos y calificaciones; el 8 % inactivo se retira durante la ventana.
2. **Envíos.** Volumen diario con estacionalidad (× 2,57 en noviembre y diciembre, rampa previa, domingos y festivos menores). Recepción con pico antes de las 10:00. Entrega programada el mismo día antes del corte; si no, el siguiente día hábil (lunes a sábado sin festivos de Colombia). El primer intento se desfasa de la hora programada; las zonas difíciles y la temporada alta retrasan más.
3. **Rutas.** Una por conductor y día. Las rutas por día y ciudad crecen con el volumen (exponente 0,7: en pico hay más rutas y más envíos por ruta). Cada envío se asigna a una ruta de su ciudad en la fecha del primer intento (S-07); la hora de inicio y fin sale de los intentos reales.
4. **Intentos y estado.** Fallo del primer intento ≈ 22 %, éxito del segundo ≈ 35 % → ≈ 14,3 % no entregados. Causas calibradas a 41/27/18/9/5 % en total, con más "zona de difícil acceso" en zonas de tráfico alto. Los eventos posteriores al fin de la ventana no ocurren: esos envíos quedan "En tránsito".
5. **Calificaciones y novedades.** Puntajes sesgados a 1 y 5, correlacionados con el desempeño de la entrega. Novedades de devolución tras el último intento y otras novedades más frecuentes en envíos con fallos.
6. **Nulos controlados** (≈ 5 % en columnas no críticas) y **anomalías A1 a A11** en filas disjuntas, registradas en el manifiesto.

## Validación del volumen completo (semilla 42)

| Verificación | Resultado |
| --- | --- |
| Envíos no entregados sobre cerrados | 14,2 % (objetivo 14,3 %) |
| Causas de fallo | 41,2 / 27,0 / 18,0 / 8,9 / 5,0 % |
| Envíos diarios promedio fuera de temporada contra diciembre | ≈ 4 400 contra ≈ 10 900 (domingos y festivos incluidos) |
| Envíos por ruta | 19,9 en promedio |
| Rutas por conductor | 200 en promedio |
| Integridad referencial de los datos base | 0 huérfanos fuera de los inyectados (A5) |
| Nulos en columnas no críticas | 4,8 % a 5,7 % |
| Señal de zonas difíciles | "Zona de difícil acceso" = 26 % de los fallos contra 15 % en el resto |
| Señal de conductores sospechosos | 24 conductores (≈ 5 %) con más del doble de la tasa mediana de fallo entre 17:00 y 19:59 |

## Carga en SQL Server

Requisitos: la base y las tablas creadas con los scripts de [`sql/`](../sql/README.md) y un `.env` copiado de `.env.example` (servidor, base y driver; la autenticación es de Windows, sin contraseña).

```powershell
python data-generation/load.py                              # las 7 tablas
python data-generation/load.py --tablas GEO_ZONAS GPS_RUTAS # solo algunas
```

| Paso | Qué hace | Por qué |
| --- | --- | --- |
| Esquema desde `INFORMATION_SCHEMA` | Lee nombres, tipos, longitudes y nulabilidad de cada columna en la base | El DDL de `sql/` es la única fuente del esquema; el script no repite tipos |
| Lectura por lotes de 50 000 filas | CSV, JSON Lines y Parquet se leen en partes | Memoria acotada aunque `TMS_ENVIOS` tenga 2 M de filas |
| Conversión y validación | Cada valor se convierte a `int`, `Decimal`, `date`, `time`, `datetime` o `str`, y se valida contra la columna | Un error dice la columna y la fila exactas, en vez de un error genérico del driver |
| `TRUNCATE` + inserción en una transacción por tabla | Vacía la tabla y la recarga; si falla, `ROLLBACK` | Idempotente: ejecutarlo dos veces deja el mismo resultado |
| `fast_executemany` de pyodbc | Envía cada lote en una sola llamada | Miles de filas por segundo en lugar de una ida y vuelta por fila |
| Verificación final | Compara filas leídas contra `COUNT_BIG(*)` de cada tabla | Termina con código 1 si alguna tabla no cuadra |

Las anomalías se cargan tal cual: la fuente no valida (S-02) y es Silver quien las detecta.

## Cómo cambiar la generación

Todo parámetro se cambia en `config.yaml`, nunca en el código. Ejemplos:

- Más volumen: `volumenes.TMS_ENVIOS`.
- Otra tasa de fallo: `envios.prob_fallo_intento1` y `envios.prob_exito_intento2` (no entregados ≈ fallo1 × (1 − éxito2)).
- Otra semilla: `semilla` (misma semilla = mismos datos).

# Silver — limpieza y conformación

Notebook `silver_transformar.py` (Databricks, PySpark y Delta), desplegado por Terraform en `/Shared/dataknow/silver/silver_transformar`. Lee el Parquet de Bronze y escribe las 7 tablas de `logitrack_<entorno>.silver`.

Parámetros: `entorno` (por defecto `dev`), `id_lote` (Data Factory envía el RunId del maestro; a mano se genera `manual-<uuid>`) y `simular_fallo` (solo pruebas: nombre de la tabla que debe fallar).

## Tareas independientes

Cada tabla es una tarea con dependencias explícitas. Si una falla, el error queda en `err_pipeline`, se omiten solo las que dependen de ella y las demás continúan. En un reintento del mismo `id_lote`, las tablas terminadas no se repiten.

```mermaid
flowchart LR
    GEO[GEO_ZONAS] --> OPE[OPE_CONDUCTORES] --> GPS[GPS_RUTAS]
    GEO & OPE & CLI[CLI_REMITENTES] --> TMS[TMS_ENVIOS] --> CAL[CAL_DESTINATARIOS] & DIR[DIR_NOVEDADES]
```

Cada fila de Bronze se etiqueta una sola vez con su versión y la primera regla que incumple, en una tabla intermedia (`operaciones.stg_silver_<tabla>`) que se borra al terminar. De ahí salen los conteos, los errores, los nulos y la tabla final, sin `.cache()`: el notebook corre en cómputo serverless.

## Flujo por tabla

1. **Deduplicación.** Duplicados exactos (A1) fuera; por llave queda la versión de mayor `fec_modificacion`. Otra versión del **mismo** lote de Bronze es un reproceso del legado (A2) y va a errores; una versión de un lote **anterior** es una actualización normal de la carga incremental y solo se reemplaza.
2. **PII primero** (conductores, calificaciones, novedades): así la tabla de errores nunca guarda el dato original.
3. **Nulos críticos:** exclusión del registro.
4. **Tipado y enriquecimiento:** marcas de tiempo, catálogos (seeds) y campos derivados.
5. **Reglas de calidad** (A3 a A10) e **integridad referencial** (A5) contra las dimensiones ya validadas en Silver.
6. **Escritura** Delta con sobrescritura atómica, comentario de tabla y columnas de linaje (`bronze_id_lote`, `bronze_fecha_ingesta_utc`, `silver_id_lote`, `silver_procesado_utc`).

## Estrategia de nulos

| Tabla | Columna | Clasificación | Estrategia |
| --- | --- | --- | --- |
| Todas | Columnas sin otra estrategia (llaves, fechas, montos, estados) | Crítica | Exclusión del registro → error `NULO_CRITICO` |
| GEO_ZONAS | `barrio_referencia` | No crítica | Imputación: `Sin referencia` |
| OPE_CONDUCTORES | `calific_promedio_acum` | No crítica | Indicador `ind_calific_nula`; se conserva nulo |
| TMS_ENVIOS | `peso_kg` | No crítica | Indicador `ind_peso_nulo`; se conserva nulo |
| TMS_ENVIOS | intentos, `fec_entrega_real`, `motivo_fallo_cod` | Estructural | Permitido: el envío aún no tiene ese evento. `Entregado` sin `fec_entrega_real` es A10 |
| GPS_RUTAS | `consumo_combustible` | No crítica | Indicador `ind_consumo_nulo`; se conserva nulo |
| CAL_DESTINATARIOS | `comentario_texto` / `canal_calificacion` | No crítica | Imputación: `Sin comentario` / `Desconocido` |
| CAL_DESTINATARIOS | `puntaje_1_5` fuera de 1 a 5 (A8) | — | Se vuelve nulo con indicador `ind_puntaje_invalido` y se registra en errores sin excluir |
| DIR_NOVEDADES | `desc_novedad` | No crítica | Imputación: `Sin descripción` |

El porcentaje de nulos de cada columna, con su clasificación y estrategia, queda en `operaciones.calidad_silver_columnas` en cada ejecución.

## Reglas y anomalías

| Código | Tabla | Regla | Tratamiento |
| --- | --- | --- | --- |
| A1 | TMS_ENVIOS | Fila idéntica en todas las columnas de la fuente | Se elimina y se cuenta en el reporte |
| A2 | TMS_ENVIOS | Mismo `id_envio` con otro contenido en el mismo lote | Gana la mayor `fec_modificacion`; la otra, a errores |
| A3 | TMS_ENVIOS | `fec_entrega_real` < `ts_recepcion` | Errores |
| A4 | TMS_ENVIOS, GPS_RUTAS | Fecha antes de 2016 o futura (hora de Bogotá) | Errores |
| A5 | Hechos | Llave sin registro válido en la dimensión de Silver | Errores (en conductores, la zona asignada se registra sin excluir) |
| A6 | TMS_ENVIOS | `motivo_fallo_cod` normalizado (mayúsculas, `_`) fuera del catálogo | Errores; los válidos ganan `motivo_fallo_desc` (R6) |
| A7 | CLI_REMITENTES | SLA como texto (`24h`, `48 horas`) | Se convierte a entero; si no se puede, errores. `ind_sla_texto` marca los convertidos |
| A8 | CAL_DESTINATARIOS | Puntaje fuera de 1 a 5 | Nulo con indicador y registro en errores |
| A9 | GPS_RUTAS | `hra_fin` ≤ `hra_inicio` o `km_recorridos` = 0 | Errores |
| A10 | TMS_ENVIOS | `Entregado` sin fecha real; intento 2 sin intento 1 | Errores |
| A11 | CAL_DESTINATARIOS, DIR_NOVEDADES | Teléfonos, correos o documentos en texto libre | Redacción (`[TELEFONO]`, `[CORREO]`, `[DOCUMENTO]`) e `ind_pii_detectada` |
| CATALOGO | GEO, OPE, DIR | Ciudad, vehículo o tipo de novedad fuera del catálogo (seeds) | Errores |

## Datos personales (PII)

| Columna | Tratamiento en Silver |
| --- | --- |
| `nomb_cond`, `apell_cond` | HMAC-SHA256 (`*_hmac`) y `nombre_enmascarado` (`J*** P***`); el original no pasa de Bronze |
| `num_doc_hash` | HMAC-SHA256 sobre el hash recibido (`num_doc_hmac`) |
| `id_agente_registro` | HMAC-SHA256 (`id_agente_hmac`) |
| `comentario_texto`, `desc_novedad` | Redacción con expresiones regulares e `ind_pii_detectada` |

La clave del HMAC es un secreto de 64 caracteres generado por Terraform, guardado en Key Vault (`hmac-pii`) y copiado al ámbito de secretos de Databricks `dataknow-<entorno>`. Un hash sin clave de un documento o un nombre se revierte por fuerza bruta; con clave, no.

## Salidas

| Objeto | Contenido |
| --- | --- |
| `silver.geo_zonas`, `cli_remitentes`, `ope_conductores`, `tms_envios`, `gps_rutas`, `cal_destinatarios`, `dir_novedades` | Datos limpios, tipados, sin duplicados ni PII directa |
| `operaciones.err_pipeline` | Tabla de errores del pipeline: lote, capa, tabla, clave, regla, motivo y registro original (sin PII). Incluye los errores de Bronze que registra Data Factory |
| `operaciones.calidad_silver_tablas` | Por lote y tabla: filas en Bronze, duplicados exactos, versiones reemplazadas, rechazados, filas en Silver y % de registros conformes |
| `operaciones.calidad_silver_columnas` | Por lote, tabla y columna: nulos, % de nulos, clasificación y estrategia |

`% conformes = filas en Silver ÷ (filas en Silver + rechazados) × 100`, sobre los registros únicos vigentes.

## Zona horaria

Data Factory escribe los `DATETIME2` de la fuente (hora de Bogotá sin zona) como instantes UTC en Parquet. El notebook trabaja con la sesión en UTC y guarda las marcas de tiempo de negocio como `TIMESTAMP_NTZ`: el valor de pared de Bogotá se conserva sin desplazamientos. Una autocomprobación compara la marca máxima leída de Bronze con la marca de agua que guardó Data Factory y detiene el notebook si difieren.

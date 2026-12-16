# Bronze — ingesta desde Azure SQL

Pipeline de Data Factory `pl_bronze_ingesta`: copia las 7 tablas de `logitrack_source` al contenedor `bronze` en Parquet, con el mínimo de transformaciones.

| Archivo | Contenido |
| --- | --- |
| `generar_pipeline.py` | Fuente legible y comentada del pipeline; genera el JSON |
| `pl_bronze_ingesta.json` | Definición nativa de Data Factory que despliega Terraform (`infra/adf.tf`) con azapi |
| `resumen_ingesta.ps1` | Lee los logs y errores de un día en `operaciones` y muestra filas, tamaño y duración por tabla (conciliación e incremental) |

Después de cambiar el generador: `python pipelines/bronze/generar_pipeline.py`. La prueba `tests/test_pipeline_bronze.py` falla si el JSON versionado no coincide con el generador.

## Flujo

```mermaid
flowchart TD
    P["Fijar_Particion<br/>anio=/mes=/dia= (hora de Bogotá)"] --> RF["Reactivar_Fuente<br/>despierta la base en pausa"] --> F
    RF -->|"falla"| EX["Registrar_Error_Conexion"] --> FX["Fallar_Conexion"]
    subgraph F["Por_Cada_Tabla (ForEach, 4 en paralelo)"]
        V["Verificar_Marca<br/>¿existe marcas_agua/TABLA.json?"] --> L["Leer_Marca_Anterior<br/>si no existe: config/marca_inicial.json"]
        L --> Q["Consultar_Ventana (Azure SQL)<br/>filas, marca nueva y columnas"]
        Q -->|"falla"| EF["Registrar_Error_Fuente"] --> FF["Fallar_Fuente"]
        Q --> I{"Si_Hay_Cambios<br/>filas > 0"}
        I -->|"sí"| C["Copiar_a_Bronze<br/>Parquet"]
        C --> M["Registrar_Marca"] --> LG["Registrar_Log_Ingesta"]
        C -->|"falla"| EC["Registrar_Error_Copia"] --> FC["Fallar_Copia"]
        I -->|"no"| S["Registrar_Sin_Cambios"]
    end
    F --> R["Registrar_Resumen_Lote"]
```

## Qué cumple y cómo

| Requisito del enunciado | Implementación |
| --- | --- |
| Ingestar desde la base SQL a la nube en Parquet o Delta | Actividad Copy de Azure SQL a Parquet (snappy) con la identidad administrada de Data Factory |
| Mantener el esquema original | La lista de columnas sale de `INFORMATION_SCHEMA.COLUMNS` en el orden y con los nombres de la fuente. Única excepción: `TIME` se guarda como texto `hh:mm:ss`, porque Parquet y Spark no tienen tipo de hora sin fecha |
| 3 columnas de auditoría | `_fecha_ingesta_utc` (marca de tiempo), `_sistema_fuente` (`azure_sql.logitrack_source`) y `_id_lote` (RunId del pipeline) |
| Partición por fecha de ingesta año/mes/día | `bronze/<TABLA>/anio=AAAA/mes=MM/dia=DD/`, fecha en hora de Bogotá (S-05) |
| Log de cada ejecución: registros, tamaño y duración | `operaciones/logs_ingesta/anio=/mes=/dia=/<TABLA>_<RunId>.json` con `filas`, `bytes` y `duracion_s` de la salida del Copy; `_resumen_<RunId>.json` con la duración total del lote |
| Modo incremental | Marca de agua por tabla en `operaciones/marcas_agua/<TABLA>.json` sobre `fec_modificacion` (S-01) |

## Incremental e idempotencia

- **Ventana:** `(marca anterior, marca nueva]`. La marca nueva es el `MAX(fec_modificacion)` anterior al segundo actual en hora de Bogotá; una fila escrita en ese mismo segundo entra en el lote siguiente.
- **Primera ejecución:** no hay marca; se lee `config/marca_inicial.json` (`1900-01-01T00:00:00`) y se copia la tabla completa.
- **La marca avanza solo si la copia terminó bien.** Si falla, la siguiente ejecución repite la misma ventana.
- **Sin filas nuevas no se escribe Parquet** y el log queda con estado `SIN_CAMBIOS`.
- **El archivo se nombra por el inicio de la ventana** (`<TABLA>_desde_<marca anterior>.parquet`): reintentar la misma ventana sobrescribe el archivo en lugar de duplicarlo.
- **Una ejecución a la vez** (`concurrency = 1`): dos lotes simultáneos leerían la misma marca.

Bronze copia la fuente tal cual, incluidos los duplicados y reprocesos inyectados (A1 y A2); Silver los resuelve.

## Errores

- Un fallo en la consulta a la fuente o en la copia de una tabla se escribe en `operaciones/errores_pipeline/anio=/mes=/dia=/<TABLA>_<RunId>.json` (lote, tabla, actividad, código y mensaje) y después una actividad **Fail** marca la ejecución como fallida para que la alerta de la Fase 4 se dispare.
- Las demás tablas siguen su curso: el ForEach no se detiene por una iteración fallida.
- Marcas, logs y errores se escriben copiando la semilla `config/fila_base.json` con columnas agregadas, sin consultar Azure SQL: se registran aunque la fuente esté caída.

## Reintentos

| Actividad | Reintentos | Por qué |
| --- | --- | --- |
| `Reactivar_Fuente` | 3, cada 60 s | La base serverless en pausa rechaza la primera conexión mientras se reanuda; se resuelve una vez por lote |
| `Consultar_Ventana` y `Copiar_a_Bronze` | Ninguno propio | Data Factory no distingue errores transitorios de definitivos. `pl_tarea_bronze` reintenta con espera exponencial y descarta los definitivos. Tiempos máximos: 10 y 30 min |
| Lecturas y escrituras en `operaciones` | 2, cada 30 s | Errores transitorios de almacenamiento |

La espera exponencial está en [`orchestration/`](../../orchestration/README.md). Cada log guarda `id_lote_maestro`, el RunId del pipeline maestro, para sumar las ejecuciones de Bronze de un mismo lote.

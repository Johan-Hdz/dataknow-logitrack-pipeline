# pipelines

Código de las tres capas de la arquitectura Medallion:

- [`unity_catalog/`](unity_catalog/README.md): validación de Unity Catalog (catálogo, esquemas y ubicaciones externas que crea Terraform).
- [`bronze/`](bronze/README.md): pipeline de Data Factory que copia la fuente de Azure SQL a Parquet con columnas de auditoría, partición por fecha de ingesta y carga incremental.
- [`silver/`](silver/README.md) (PySpark y Delta Lake en Databricks): limpieza, tipado, deduplicación, integridad referencial, enmascaramiento y reporte de calidad.
- [`gold/`](gold/README.md) (PySpark y Delta Lake en Databricks): modelo en estrella, reglas de negocio, agregaciones y KPIs ejecutivos.

- [`calidad/`](calidad/README.md): nueve pruebas automatizadas de calidad sobre Silver y Gold.

Estado: Fase 3 completa (Bronze, Silver, Gold y pruebas de calidad). Evidencias en [`docs/evidencias/fase3/`](../docs/evidencias/fase3/README.md). La orquestación diaria es la Fase 4.

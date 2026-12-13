# pipelines

Transformaciones de la arquitectura Medallion en PySpark y Delta Lake:

- `bronze/`: ingesta incremental desde la fuente SQL con columnas de auditoría.
- `silver/`: limpieza, tipado, deduplicación, integridad referencial, enmascaramiento y reporte de calidad.
- `gold/`: modelo en estrella, reglas de negocio, agregaciones y KPIs ejecutivos.

Estado: pendiente (Fase 3).

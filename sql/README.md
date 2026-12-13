# sql

DDL en T-SQL de la base fuente `logitrack_source`.

- Se ejecuta en SQL Server Express (Fase 1) y se reutiliza en Azure SQL Database (Fase 2).
- Las dimensiones declaran llave primaria; los hechos no declaran llaves foráneas (supuesto S-02), para que los huérfanos inyectados se detecten en Silver.

Estado: en construcción (Sprint 2).

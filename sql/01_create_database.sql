/* =============================================================================
   01_create_database.sql
   Crea la base fuente local de LogiTrack en SQL Server Express.

   Solo para el entorno local (Fase 1). En Azure SQL Database la base la crea
   Terraform (Fase 2) y este script no se ejecuta.
   Idempotente: si la base ya existe, no hace nada.
   ============================================================================= */

IF DB_ID(N'logitrack_source') IS NULL
BEGIN
    CREATE DATABASE logitrack_source;
END;
GO

-- Modelo de recuperación SIMPLE: base de desarrollo que se regenera desde la
-- semilla; evita que el log crezca durante la carga masiva.
ALTER DATABASE logitrack_source SET RECOVERY SIMPLE;
GO

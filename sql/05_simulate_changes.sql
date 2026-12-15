/* =============================================================================
   05_simulate_changes.sql
   Paso 3.6: simula un lote de operación en la fuente para probar la ingesta
   incremental de Bronze.

   Cambios (todos con fec_modificacion = hora actual de Bogotá, S-05):
     1. TMS_ENVIOS: 300 envíos "En tránsito" se entregan (actualización).
     2. TMS_ENVIOS: 1 000 envíos nuevos recibidos hoy (inserción), copiando los
        demás valores de envíos recientes reales.
     3. OPE_CONDUCTORES: 5 conductores cambian su calificación acumulada
        (actualización de una dimensión).

   Resultado esperado en la siguiente ejecución de pl_bronze_ingesta:
     TMS_ENVIOS 1 300 filas, OPE_CONDUCTORES 5 filas y las otras 5 tablas
     SIN_CAMBIOS.

   Cada ejecución del script es un lote nuevo (ids nuevos, otros envíos): no
   repite cambios anteriores. Se ejecuta en una transacción: o se aplican los
   tres cambios o ninguno.

   Ejecutar en Azure SQL (base logitrack_source) desde el Editor de consultas
   del portal, con el administrador de Entra ID. Data Factory no puede
   ejecutarlo: solo tiene db_datareader.
   ============================================================================= */

SET NOCOUNT ON;
SET XACT_ABORT ON;

DECLARE @ahora DATETIME2(0) =
    CONVERT(DATETIME2(0), SYSDATETIMEOFFSET() AT TIME ZONE 'SA Pacific Standard Time');
DECLARE @hoy DATE = CAST(@ahora AS DATE);
DECLARE @id_max BIGINT = (SELECT MAX(id_envio) FROM dbo.TMS_ENVIOS);

BEGIN TRANSACTION;

/* 1. Entregar 300 envíos que estaban en tránsito al cierre de la ventana */
WITH en_transito AS (
    SELECT TOP (300) *
    FROM dbo.TMS_ENVIOS
    WHERE estado_final = N'En tránsito'
    ORDER BY fec_recepcion, id_envio
)
UPDATE en_transito
SET fec_intento1       = @hoy,
    hra_intento1       = CAST(@ahora AS TIME(0)),
    resultado_intento1 = N'Exitoso',
    fec_entrega_real   = @ahora,
    estado_final       = N'Entregado',
    motivo_fallo_cod   = NULL,
    fec_modificacion   = @ahora;

/* 2. Recibir 1 000 envíos nuevos: mismos remitentes, conductores, zonas, tipos,
      pesos y valores que envíos recientes reales; ids consecutivos al máximo */
INSERT INTO dbo.TMS_ENVIOS (
    id_envio, id_remitente, cond_id, id_zona_destino, tip_paquete, peso_kg,
    fec_recepcion, hra_recepcion, fec_entrega_programada,
    fec_intento1, hra_intento1, resultado_intento1,
    fec_intento2, hra_intento2, resultado_intento2,
    fec_entrega_real, estado_final, motivo_fallo_cod, vr_declarado, fec_modificacion
)
SELECT
    @id_max + ROW_NUMBER() OVER (ORDER BY m.id_envio),
    m.id_remitente, m.cond_id, m.id_zona_destino, m.tip_paquete, m.peso_kg,
    @hoy,
    CAST(@ahora AS TIME(0)),
    DATEADD(HOUR, 18, CAST(DATEADD(DAY, 1, @hoy) AS DATETIME2(0))),  -- mañana a las 18:00
    NULL, NULL, NULL,
    NULL, NULL, NULL,
    NULL, N'En tránsito', NULL, m.vr_declarado, @ahora
FROM (
    SELECT TOP (1000) *
    FROM dbo.TMS_ENVIOS
    WHERE fec_recepcion <= '2026-11-30'
    ORDER BY id_envio DESC
) AS m;

/* 3. Actualizar la calificación de 5 conductores activos (dimensión) */
WITH conductores AS (
    SELECT TOP (5) *
    FROM dbo.OPE_CONDUCTORES
    WHERE activo = 1 AND calific_promedio_acum IS NOT NULL
    ORDER BY cond_id
)
UPDATE conductores
SET calific_promedio_acum = CASE WHEN calific_promedio_acum <= 4.95
                                 THEN calific_promedio_acum + 0.05
                                 ELSE calific_promedio_acum - 0.05 END,
    fec_modificacion      = @ahora;

COMMIT TRANSACTION;

/* Resultado: filas cambiadas en este lote, por tabla */
SELECT 'TMS_ENVIOS' AS tabla,
       SUM(CASE WHEN id_envio > @id_max THEN 1 ELSE 0 END) AS insertadas,
       SUM(CASE WHEN id_envio <= @id_max THEN 1 ELSE 0 END) AS actualizadas,
       COUNT(*) AS total_cambios,
       @ahora AS fec_modificacion_bogota
FROM dbo.TMS_ENVIOS
WHERE fec_modificacion = @ahora
UNION ALL
SELECT 'OPE_CONDUCTORES', 0, COUNT(*), COUNT(*), @ahora
FROM dbo.OPE_CONDUCTORES
WHERE fec_modificacion = @ahora;

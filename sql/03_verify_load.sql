/* =============================================================================
   03_verify_load.sql
   Evidencia de la carga de la Fase 1 en logitrack_source.

   Resultado 1: SELECT COUNT(*) por tabla contra el volumen mínimo del enunciado.
   Resultado 2: cobertura temporal de los envíos (al menos 12 meses).
   Resultado 3: anomalías intencionales presentes en la fuente (se detectan en Silver).

   Ejecutar con logitrack_source como base activa.
   ============================================================================= */

SET NOCOUNT ON;

/* 1. Conteo por tabla contra el mínimo exigido */
WITH conteos AS (
    SELECT 'GEO_ZONAS' AS tabla, COUNT_BIG(*) AS filas, 300 AS minimo_exigido FROM dbo.GEO_ZONAS
    UNION ALL SELECT 'CLI_REMITENTES', COUNT_BIG(*), 200 FROM dbo.CLI_REMITENTES
    UNION ALL SELECT 'OPE_CONDUCTORES', COUNT_BIG(*), 500 FROM dbo.OPE_CONDUCTORES
    UNION ALL SELECT 'TMS_ENVIOS', COUNT_BIG(*), 2000000 FROM dbo.TMS_ENVIOS
    UNION ALL SELECT 'GPS_RUTAS', COUNT_BIG(*), 100000 FROM dbo.GPS_RUTAS
    UNION ALL SELECT 'CAL_DESTINATARIOS', COUNT_BIG(*), 300000 FROM dbo.CAL_DESTINATARIOS
    UNION ALL SELECT 'DIR_NOVEDADES', COUNT_BIG(*), 150000 FROM dbo.DIR_NOVEDADES
)
SELECT
    tabla,
    filas,
    minimo_exigido,
    CASE WHEN filas >= minimo_exigido THEN 'CUMPLE' ELSE 'NO CUMPLE' END AS estado
FROM conteos
UNION ALL
SELECT 'TOTAL', SUM(filas), SUM(minimo_exigido),
       CASE WHEN MIN(CASE WHEN filas >= minimo_exigido THEN 1 ELSE 0 END) = 1 THEN 'CUMPLE' ELSE 'NO CUMPLE' END
FROM conteos;

/* 2. Cobertura temporal de los envíos (ventana válida 2025-12-01 a 2026-11-30).
      MIN y MAX incluyen las fechas fuera de rango inyectadas a propósito (A4). */
SELECT
    MIN(fec_recepcion) AS primera_recepcion,
    MAX(fec_recepcion) AS ultima_recepcion,
    COUNT(DISTINCT CASE WHEN fec_recepcion BETWEEN '2025-12-01' AND '2026-11-30'
                        THEN YEAR(fec_recepcion) * 100 + MONTH(fec_recepcion) END) AS meses_en_ventana,
    SUM(CASE WHEN fec_recepcion < '2025-12-01' OR fec_recepcion > '2026-11-30' THEN 1 ELSE 0 END)
        AS fuera_de_ventana_A4
FROM dbo.TMS_ENVIOS;

/* 3. Anomalías intencionales visibles en la fuente */
SELECT 'A1 duplicados exactos en TMS_ENVIOS' AS anomalia, COUNT_BIG(*) AS filas
FROM (
    SELECT id_envio
    FROM dbo.TMS_ENVIOS
    GROUP BY id_envio, id_remitente, cond_id, id_zona_destino, fec_recepcion, hra_recepcion,
             estado_final, vr_declarado, fec_modificacion
    HAVING COUNT(*) > 1
) AS d
UNION ALL
SELECT 'A1 + A2 id_envio repetido', COUNT_BIG(*)
FROM (SELECT id_envio FROM dbo.TMS_ENVIOS GROUP BY id_envio HAVING COUNT(*) > 1) AS r
UNION ALL
SELECT 'A3 entrega antes de la recepción', COUNT_BIG(*)
FROM dbo.TMS_ENVIOS
WHERE fec_recepcion BETWEEN '2025-12-01' AND '2026-11-30'   -- excluye las fechas alteradas por A4
  AND fec_entrega_real < DATEADD(SECOND, DATEDIFF(SECOND, CAST('00:00:00' AS TIME(0)), hra_recepcion),
                                 CAST(fec_recepcion AS DATETIME2(0)))
UNION ALL
SELECT 'A5 conductor inexistente en TMS_ENVIOS', COUNT_BIG(*)
FROM dbo.TMS_ENVIOS AS e
WHERE NOT EXISTS (SELECT 1 FROM dbo.OPE_CONDUCTORES AS c WHERE c.cond_id = e.cond_id)
UNION ALL
SELECT 'A5 envío inexistente en CAL_DESTINATARIOS', COUNT_BIG(*)
FROM dbo.CAL_DESTINATARIOS AS c
WHERE NOT EXISTS (SELECT 1 FROM dbo.TMS_ENVIOS AS e WHERE e.id_envio = c.id_envio)
UNION ALL
SELECT 'A7 SLA con texto no numérico', COUNT_BIG(*)
FROM dbo.CLI_REMITENTES
WHERE TRY_CAST(sla_entrega_horas AS INT) IS NULL
UNION ALL
SELECT 'A8 puntaje fuera de 1 a 5', COUNT_BIG(*)
FROM dbo.CAL_DESTINATARIOS
WHERE puntaje_1_5 NOT BETWEEN 1 AND 5
UNION ALL
SELECT 'A9 ruta con fin antes del inicio o km = 0', COUNT_BIG(*)
FROM dbo.GPS_RUTAS
WHERE hra_fin < hra_inicio OR km_recorridos = 0
UNION ALL
SELECT 'A10 Entregado sin fecha de entrega', COUNT_BIG(*)
FROM dbo.TMS_ENVIOS
WHERE estado_final = N'Entregado' AND fec_entrega_real IS NULL;

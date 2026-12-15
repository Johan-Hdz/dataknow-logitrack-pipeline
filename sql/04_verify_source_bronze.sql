/* =============================================================================
   04_verify_source_bronze.sql
   Paso 3.2: verifica que la fuente en Azure SQL está lista para la ingesta
   incremental de Bronze con Data Factory.

   Resultado 1: usuarios de Entra ID en la base y sus roles. La identidad de
                Data Factory (adf-...) debe existir y tener solo db_datareader
                (mínimo privilegio: Bronze solo lee la fuente).
   Resultado 2: por tabla, filas, rango de la marca de agua (fec_modificacion),
                filas con marca en el futuro e índice sobre la marca.
                - Una marca en el futuro adelantaría la marca de agua y haría
                  que la ingesta se salte los cambios reales posteriores.
                - El índice evita leer la tabla completa en cada ejecución
                  incremental.

   Hora de referencia: America/Bogota (supuesto S-05), igual que el valor por
   defecto de fec_modificacion en 02_create_tables.sql.

   Ejecutar en Azure SQL (base logitrack_source) desde el Editor de consultas
   del portal. Solo lectura: no modifica nada.
   ============================================================================= */

SET NOCOUNT ON;

/* 1. Identidad de Data Factory y sus roles */
WITH usuarios AS (
    SELECT
        dp.name      AS usuario,
        dp.type_desc AS tipo,
        STRING_AGG(r.name, ', ') WITHIN GROUP (ORDER BY r.name) AS roles
    FROM sys.database_principals AS dp
    LEFT JOIN sys.database_role_members AS rm ON rm.member_principal_id = dp.principal_id
    LEFT JOIN sys.database_principals  AS r  ON r.principal_id = rm.role_principal_id
    WHERE dp.type IN ('E', 'X')  -- usuarios y grupos de Entra ID
    GROUP BY dp.name, dp.type_desc
)
SELECT
    usuario,
    tipo,
    ISNULL(roles, '(sin roles)') AS roles,
    CASE
        WHEN usuario NOT LIKE 'adf-%'   THEN '-'
        WHEN roles = 'db_datareader'    THEN 'OK: solo lectura'
        ELSE 'REVISAR: debe tener solo db_datareader'
    END AS estado
FROM usuarios
UNION ALL
SELECT '(Data Factory)', '-', '-',
       'FALTA: ejecutar terraform -chdir=infra output -raw sql_permisos_data_factory'
WHERE NOT EXISTS (SELECT 1 FROM usuarios WHERE usuario LIKE 'adf-%');

/* 2. Marca de agua por tabla */
DECLARE @ahora_bogota DATETIME2(0) =
    CONVERT(DATETIME2(0), SYSDATETIMEOFFSET() AT TIME ZONE 'SA Pacific Standard Time');

WITH marcas AS (
    SELECT 'GEO_ZONAS' AS tabla, COUNT_BIG(*) AS filas,
           MIN(fec_modificacion) AS marca_min, MAX(fec_modificacion) AS marca_max,
           SUM(CASE WHEN fec_modificacion > @ahora_bogota THEN 1 ELSE 0 END) AS marcas_futuras
    FROM dbo.GEO_ZONAS
    UNION ALL
    SELECT 'CLI_REMITENTES', COUNT_BIG(*), MIN(fec_modificacion), MAX(fec_modificacion),
           SUM(CASE WHEN fec_modificacion > @ahora_bogota THEN 1 ELSE 0 END)
    FROM dbo.CLI_REMITENTES
    UNION ALL
    SELECT 'OPE_CONDUCTORES', COUNT_BIG(*), MIN(fec_modificacion), MAX(fec_modificacion),
           SUM(CASE WHEN fec_modificacion > @ahora_bogota THEN 1 ELSE 0 END)
    FROM dbo.OPE_CONDUCTORES
    UNION ALL
    SELECT 'TMS_ENVIOS', COUNT_BIG(*), MIN(fec_modificacion), MAX(fec_modificacion),
           SUM(CASE WHEN fec_modificacion > @ahora_bogota THEN 1 ELSE 0 END)
    FROM dbo.TMS_ENVIOS
    UNION ALL
    SELECT 'GPS_RUTAS', COUNT_BIG(*), MIN(fec_modificacion), MAX(fec_modificacion),
           SUM(CASE WHEN fec_modificacion > @ahora_bogota THEN 1 ELSE 0 END)
    FROM dbo.GPS_RUTAS
    UNION ALL
    SELECT 'CAL_DESTINATARIOS', COUNT_BIG(*), MIN(fec_modificacion), MAX(fec_modificacion),
           SUM(CASE WHEN fec_modificacion > @ahora_bogota THEN 1 ELSE 0 END)
    FROM dbo.CAL_DESTINATARIOS
    UNION ALL
    SELECT 'DIR_NOVEDADES', COUNT_BIG(*), MIN(fec_modificacion), MAX(fec_modificacion),
           SUM(CASE WHEN fec_modificacion > @ahora_bogota THEN 1 ELSE 0 END)
    FROM dbo.DIR_NOVEDADES
),
indices AS (
    -- Tablas con un índice cuya primera columna es fec_modificacion
    SELECT DISTINCT OBJECT_NAME(i.object_id) AS tabla
    FROM sys.indexes AS i
    JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
    JOIN sys.columns       AS c  ON c.object_id = ic.object_id AND c.column_id = ic.column_id
    WHERE ic.key_ordinal = 1
      AND c.name = 'fec_modificacion'
      AND OBJECTPROPERTY(i.object_id, 'IsUserTable') = 1
)
SELECT tabla, filas, marca_min, marca_max, marcas_futuras, indice_marca, ahora_bogota, estado
FROM (
    SELECT
        m.tabla,
        m.filas,
        m.marca_min,
        m.marca_max,
        m.marcas_futuras,
        CASE WHEN ix.tabla IS NULL THEN 'No' ELSE 'Sí' END AS indice_marca,
        @ahora_bogota AS ahora_bogota,
        CASE WHEN m.marcas_futuras = 0 AND ix.tabla IS NOT NULL THEN 'OK' ELSE 'REVISAR' END AS estado,
        0 AS orden
    FROM marcas AS m
    LEFT JOIN indices AS ix ON ix.tabla = m.tabla
    UNION ALL
    SELECT 'TOTAL', SUM(filas), MIN(marca_min), MAX(marca_max), SUM(marcas_futuras), '-', @ahora_bogota,
           CASE WHEN SUM(marcas_futuras) = 0 THEN 'OK' ELSE 'REVISAR' END,
           1
    FROM marcas
) AS r
ORDER BY orden, filas;

/* =============================================================================
   02_create_tables.sql
   DDL de las 7 tablas fuente del sistema transaccional de LogiTrack.

   - Nombres de tabla y columna exactos del enunciado (Escenario D).
   - Columna técnica adicional en todas las tablas: fec_modificacion, marca de
     agua para la ingesta incremental de Bronze (supuesto S-01).
   - Las dimensiones y la mayoría de los hechos tienen llave primaria.
     TMS_ENVIOS no tiene restricción de unicidad: el sistema legado admite
     duplicados exactos (anomalía A1) y reprocesos del mismo id_envio (A2),
     que Bronze copia tal cual y Silver resuelve.
   - Sin llaves foráneas ni CHECK (supuesto S-02): la fuente es un sistema
     legado sin validación; los huérfanos (A5) y valores fuera de rango (A8)
     deben poder existir aquí para que Silver los detecte.
   - Fechas con hora como DATETIME2(0) (regla R1). Las columnas fec_* y hra_*
     separadas del enunciado se conservan como DATE + TIME(0).
   - Montos en COP (supuesto S-10). Texto con acentos en NVARCHAR.

   Compatible con SQL Server 2016+ y Azure SQL Database.
   Idempotente: elimina y vuelve a crear las tablas (la fuente se regenera
   siempre desde la semilla del generador).
   ============================================================================= */

SET NOCOUNT ON;
GO

-- Protección: no crear las tablas en master por error.
IF DB_NAME() IN (N'master', N'model', N'msdb', N'tempdb')
BEGIN
    RAISERROR(N'Ejecuta este script en logitrack_source (sqlcmd -d logitrack_source).', 16, 1);
    SET NOEXEC ON;
END;
GO

-- Hora de negocio America/Bogota (supuesto S-05). Windows la nombra
-- 'SA Pacific Standard Time' (UTC-5, sin horario de verano).
-- Se usa como valor por defecto de fec_modificacion.

DROP TABLE IF EXISTS dbo.DIR_NOVEDADES;
DROP TABLE IF EXISTS dbo.CAL_DESTINATARIOS;
DROP TABLE IF EXISTS dbo.GPS_RUTAS;
DROP TABLE IF EXISTS dbo.TMS_ENVIOS;
DROP TABLE IF EXISTS dbo.OPE_CONDUCTORES;
DROP TABLE IF EXISTS dbo.CLI_REMITENTES;
DROP TABLE IF EXISTS dbo.GEO_ZONAS;
GO

/* -----------------------------------------------------------------------------
   Dimensiones
   ----------------------------------------------------------------------------- */

CREATE TABLE dbo.GEO_ZONAS (
    id_zona                 INT             NOT NULL,
    nom_zona                NVARCHAR(80)    NOT NULL,
    id_ciudad               SMALLINT        NOT NULL,   -- catálogo seed de ciudades (S-06)
    barrio_referencia       NVARCHAR(80)    NULL,       -- nulo no crítico (~5 %)
    latitud_centroide       DECIMAL(9, 6)   NOT NULL,
    longitud_centroide      DECIMAL(9, 6)   NOT NULL,
    nivel_trafico_prom      DECIMAL(3, 2)   NOT NULL,   -- escala 1.00 a 5.00
    tip_zona                NVARCHAR(20)    NOT NULL,
    distancia_bodega_km     DECIMAL(6, 2)   NOT NULL,
    fec_modificacion        DATETIME2(0)    NOT NULL
        CONSTRAINT DF_GEO_ZONAS_fec_mod
        DEFAULT (CONVERT(DATETIME2(0), SYSDATETIMEOFFSET() AT TIME ZONE 'SA Pacific Standard Time')),
    CONSTRAINT PK_GEO_ZONAS PRIMARY KEY CLUSTERED (id_zona)
);
GO

CREATE TABLE dbo.CLI_REMITENTES (
    id_remitente            INT             NOT NULL,
    razon_social            NVARCHAR(120)   NOT NULL,
    tipo_cliente            NVARCHAR(40)    NOT NULL,   -- texto libre del legado; Gold lo estandariza
    ciudad_principal        NVARCHAR(60)    NOT NULL,   -- nombre de ciudad, no id
    sla_entrega_horas       VARCHAR(20)     NOT NULL,   -- texto: admite "24h", "48 horas" (A7)
    penalidad_porc          DECIMAL(5, 2)   NOT NULL,   -- 2.00 a 8.00
    activo                  BIT             NOT NULL,
    fec_modificacion        DATETIME2(0)    NOT NULL
        CONSTRAINT DF_CLI_REMITENTES_fec_mod
        DEFAULT (CONVERT(DATETIME2(0), SYSDATETIMEOFFSET() AT TIME ZONE 'SA Pacific Standard Time')),
    CONSTRAINT PK_CLI_REMITENTES PRIMARY KEY CLUSTERED (id_remitente)
);
GO

CREATE TABLE dbo.OPE_CONDUCTORES (
    cond_id                 INT             NOT NULL,
    nomb_cond               NVARCHAR(60)    NOT NULL,   -- PII directa
    apell_cond              NVARCHAR(60)    NOT NULL,   -- PII directa
    tip_doc                 VARCHAR(3)      NOT NULL,   -- CC, CE, PPT, PA
    num_doc_hash            CHAR(64)        NOT NULL,   -- SHA-256 hex, ya viene enmascarado
    fec_ingreso             DATE            NOT NULL,
    id_ciudad_base          SMALLINT        NOT NULL,   -- catálogo seed de ciudades (S-06)
    tip_vehiculo            NVARCHAR(20)    NOT NULL,   -- texto libre del legado; Gold lo estandariza
    cod_zona_asignada       INT             NOT NULL,   -- referencia lógica a GEO_ZONAS.id_zona
    activo                  BIT             NOT NULL,
    calific_promedio_acum   DECIMAL(3, 2)   NULL,       -- 1.00 a 5.00; nulo no crítico (~5 %)
    fec_modificacion        DATETIME2(0)    NOT NULL
        CONSTRAINT DF_OPE_CONDUCTORES_fec_mod
        DEFAULT (CONVERT(DATETIME2(0), SYSDATETIMEOFFSET() AT TIME ZONE 'SA Pacific Standard Time')),
    CONSTRAINT PK_OPE_CONDUCTORES PRIMARY KEY CLUSTERED (cond_id)
);
GO

/* -----------------------------------------------------------------------------
   Hechos
   ----------------------------------------------------------------------------- */

CREATE TABLE dbo.TMS_ENVIOS (
    id_envio                BIGINT          NOT NULL,   -- sin restricción de unicidad (A1, A2)
    id_remitente            INT             NOT NULL,
    cond_id                 INT             NOT NULL,
    id_zona_destino         INT             NOT NULL,
    tip_paquete             NVARCHAR(20)    NOT NULL,
    peso_kg                 DECIMAL(7, 3)   NULL,       -- nulo no crítico (~5 %)
    fec_recepcion           DATE            NOT NULL,
    hra_recepcion           TIME(0)         NOT NULL,
    fec_entrega_programada  DATETIME2(0)    NOT NULL,   -- con hora (R1)
    fec_intento1            DATE            NULL,       -- nulo si aún no hay intento
    hra_intento1            TIME(0)         NULL,
    resultado_intento1      NVARCHAR(20)    NULL,       -- Exitoso, Fallido
    fec_intento2            DATE            NULL,       -- nulo estructural: sin segundo intento
    hra_intento2            TIME(0)         NULL,
    resultado_intento2      NVARCHAR(20)    NULL,
    fec_entrega_real        DATETIME2(0)    NULL,       -- con hora (R1); nulo si no se entregó
    estado_final            NVARCHAR(30)    NOT NULL,   -- Entregado, Devuelto al remitente, En tránsito
    motivo_fallo_cod        VARCHAR(20)     NULL,       -- código del legado; admite valores sucios (A6)
    vr_declarado            DECIMAL(14, 2)  NOT NULL,   -- COP
    fec_modificacion        DATETIME2(0)    NOT NULL
        CONSTRAINT DF_TMS_ENVIOS_fec_mod
        DEFAULT (CONVERT(DATETIME2(0), SYSDATETIMEOFFSET() AT TIME ZONE 'SA Pacific Standard Time'))
);
GO

-- Índice agrupado no único: ordena físicamente por id_envio sin impedir
-- duplicados, y acelera la búsqueda puntual de un envío.
CREATE CLUSTERED INDEX CIX_TMS_ENVIOS_id_envio ON dbo.TMS_ENVIOS (id_envio);
GO

CREATE TABLE dbo.GPS_RUTAS (
    id_ruta                 INT             NOT NULL,
    cond_id                 INT             NOT NULL,
    fec_ruta                DATE            NOT NULL,
    hra_inicio              TIME(0)         NOT NULL,
    hra_fin                 TIME(0)         NOT NULL,   -- admite hra_fin < hra_inicio (A9)
    km_recorridos           DECIMAL(7, 2)   NOT NULL,   -- admite 0 (A9)
    num_paradas_plan        SMALLINT        NOT NULL,
    num_paradas_real        SMALLINT        NOT NULL,
    desviacion_ruta_km      DECIMAL(7, 2)   NOT NULL,
    consumo_combustible     DECIMAL(7, 2)   NULL,       -- litros; 0 en bicicletas; nulo no crítico (~5 %)
    fec_modificacion        DATETIME2(0)    NOT NULL
        CONSTRAINT DF_GPS_RUTAS_fec_mod
        DEFAULT (CONVERT(DATETIME2(0), SYSDATETIMEOFFSET() AT TIME ZONE 'SA Pacific Standard Time')),
    CONSTRAINT PK_GPS_RUTAS PRIMARY KEY CLUSTERED (id_ruta)
);
GO

CREATE TABLE dbo.CAL_DESTINATARIOS (
    id_calificacion         INT             NOT NULL,
    id_envio                BIGINT          NOT NULL,
    fec_calificacion        DATETIME2(0)    NOT NULL,
    puntaje_1_5             TINYINT         NOT NULL,   -- admite 0, 6, 99 (A8)
    comentario_texto        NVARCHAR(500)   NULL,       -- texto libre, posible PII (A11)
    canal_calificacion      NVARCHAR(20)    NULL,       -- nulo no crítico (~5 %)
    fec_modificacion        DATETIME2(0)    NOT NULL
        CONSTRAINT DF_CAL_DESTINATARIOS_fec_mod
        DEFAULT (CONVERT(DATETIME2(0), SYSDATETIMEOFFSET() AT TIME ZONE 'SA Pacific Standard Time')),
    CONSTRAINT PK_CAL_DESTINATARIOS PRIMARY KEY CLUSTERED (id_calificacion)
);
GO

CREATE TABLE dbo.DIR_NOVEDADES (
    id_novedad              INT             NOT NULL,
    id_envio                BIGINT          NOT NULL,
    fec_novedad             DATETIME2(0)    NOT NULL,   -- con hora: ordena la trazabilidad (R10)
    tip_novedad             NVARCHAR(30)    NOT NULL,
    desc_novedad            NVARCHAR(500)   NULL,       -- texto libre; nulo no crítico (~5 %)
    id_agente_registro      INT             NOT NULL,   -- identificador de empleado
    requiere_accion         BIT             NOT NULL,
    fec_modificacion        DATETIME2(0)    NOT NULL
        CONSTRAINT DF_DIR_NOVEDADES_fec_mod
        DEFAULT (CONVERT(DATETIME2(0), SYSDATETIMEOFFSET() AT TIME ZONE 'SA Pacific Standard Time')),
    CONSTRAINT PK_DIR_NOVEDADES PRIMARY KEY CLUSTERED (id_novedad)
);
GO

/* -----------------------------------------------------------------------------
   Índices para la ingesta incremental (lectura por marca de agua, S-01)
   ----------------------------------------------------------------------------- */

CREATE NONCLUSTERED INDEX IX_GEO_ZONAS_fec_mod         ON dbo.GEO_ZONAS (fec_modificacion);
CREATE NONCLUSTERED INDEX IX_CLI_REMITENTES_fec_mod    ON dbo.CLI_REMITENTES (fec_modificacion);
CREATE NONCLUSTERED INDEX IX_OPE_CONDUCTORES_fec_mod   ON dbo.OPE_CONDUCTORES (fec_modificacion);
CREATE NONCLUSTERED INDEX IX_TMS_ENVIOS_fec_mod        ON dbo.TMS_ENVIOS (fec_modificacion);
CREATE NONCLUSTERED INDEX IX_GPS_RUTAS_fec_mod         ON dbo.GPS_RUTAS (fec_modificacion);
CREATE NONCLUSTERED INDEX IX_CAL_DESTINATARIOS_fec_mod ON dbo.CAL_DESTINATARIOS (fec_modificacion);
CREATE NONCLUSTERED INDEX IX_DIR_NOVEDADES_fec_mod     ON dbo.DIR_NOVEDADES (fec_modificacion);
GO

/* Verificación: debe listar las 7 tablas con 0 filas. */
SELECT t.name AS tabla, SUM(p.rows) AS filas
FROM sys.tables AS t
JOIN sys.partitions AS p ON p.object_id = t.object_id AND p.index_id IN (0, 1)
WHERE t.schema_id = SCHEMA_ID(N'dbo')
GROUP BY t.name
ORDER BY t.name;
GO

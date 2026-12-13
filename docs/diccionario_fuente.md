# Diccionario de datos — base fuente `logitrack_source`

Esquema de las 7 tablas del sistema transaccional de LogiTrack que actúan como origen del pipeline. El DDL está en [`sql/02_create_tables.sql`](../sql/02_create_tables.sql). Los nombres de tabla y columna son los exactos del enunciado; la única columna agregada es `fec_modificacion`.

## Decisiones de diseño

| Decisión | Justificación |
| --- | --- |
| `fec_modificacion DATETIME2(0)` en todas las tablas, con valor por defecto en hora de Bogotá | Marca de agua para la ingesta incremental de Bronze (S-01): un envío cambia de estado después de recibirse y una marca sobre `fec_recepcion` perdería esas actualizaciones |
| Llave primaria en 6 tablas; `TMS_ENVIOS` sin restricción de unicidad, con índice agrupado no único sobre `id_envio` | El legado debe poder contener duplicados exactos (A1) y reprocesos del mismo envío (A2); Bronze los copia sin cambios y Silver los resuelve |
| Sin llaves foráneas ni restricciones CHECK | La fuente simula un sistema legado sin validación (S-02); los huérfanos (A5) y los valores fuera de rango (A8, A9) deben existir para que Silver los detecte |
| Fechas con hora en `DATETIME2(0)`; pares `fec_*`/`hra_*` del enunciado como `DATE` + `TIME(0)` | Las métricas se calculan en horas y el SLA tiene corte a las 10:00 (R1); se respetan las columnas separadas del enunciado |
| `sla_entrega_horas` como `VARCHAR(20)` | El legado guarda valores como `24h` o `48 horas` (A7); Silver los convierte a número |
| `tipo_cliente`, `tip_vehiculo`, `tip_zona` y `tip_paquete` como texto libre | El enunciado pide estandarizarlos a catálogos controlados en Gold; la fuente trae variantes de escritura |
| Texto en `NVARCHAR` | Nombres, barrios y comentarios con tildes y ñ |
| Montos en `DECIMAL` y en COP | Sin errores de redondeo de punto flotante (S-10) |
| Índice no agrupado sobre `fec_modificacion` en cada tabla | La lectura incremental filtra por esa columna |
| Esquema `dbo` | Un solo sistema fuente; el control de acceso de la solución se hace en las capas del lago (Fase 5) |
| El script elimina y vuelve a crear las tablas | La fuente se regenera siempre desde la semilla; el resultado es idéntico en cada ejecución |

Convenciones de la columna **Nulo**: **No** = obligatorio; **Sí (no crítico)** = recibe ≈ 5 % de nulos controlados; **Sí (estructural)** = nulo con significado de negocio (por ejemplo, sin segundo intento); no cuenta como defecto en el reporte de calidad.

## GEO_ZONAS — 300 filas — dimensión

| Columna | Tipo | Nulo | Descripción | Sensible |
| --- | --- | --- | --- | --- |
| `id_zona` | INT | No | Llave primaria | No |
| `nom_zona` | NVARCHAR(80) | No | Nombre de la zona de reparto | No |
| `id_ciudad` | SMALLINT | No | Ciudad (catálogo de 10 ciudades, S-06) | No |
| `barrio_referencia` | NVARCHAR(80) | Sí (no crítico) | Barrio de referencia | No |
| `latitud_centroide` | DECIMAL(9,6) | No | Latitud del centroide | No (dato de zona) |
| `longitud_centroide` | DECIMAL(9,6) | No | Longitud del centroide | No (dato de zona) |
| `nivel_trafico_prom` | DECIMAL(3,2) | No | Tráfico promedio, escala 1 a 5 | No |
| `tip_zona` | NVARCHAR(20) | No | Tipo de zona (residencial, comercial, industrial, mixta) | No |
| `distancia_bodega_km` | DECIMAL(6,2) | No | Distancia a la bodega | No |
| `fec_modificacion` | DATETIME2(0) | No | Última modificación (técnica) | No |

## CLI_REMITENTES — 200 filas — dimensión

| Columna | Tipo | Nulo | Descripción | Sensible |
| --- | --- | --- | --- | --- |
| `id_remitente` | INT | No | Llave primaria | No |
| `razon_social` | NVARCHAR(120) | No | Nombre de la empresa cliente | Confidencial comercial |
| `tipo_cliente` | NVARCHAR(40) | No | Industria en texto libre | No |
| `ciudad_principal` | NVARCHAR(60) | No | Nombre de la ciudad principal | No |
| `sla_entrega_horas` | VARCHAR(20) | No | SLA contratado en horas, como texto (A7) | Confidencial comercial |
| `penalidad_porc` | DECIMAL(5,2) | No | Penalización por incumplimiento, 2 a 8 % | Confidencial comercial |
| `activo` | BIT | No | Cliente activo | No |
| `fec_modificacion` | DATETIME2(0) | No | Última modificación (técnica) | No |

## OPE_CONDUCTORES — 500 filas — dimensión

| Columna | Tipo | Nulo | Descripción | Sensible |
| --- | --- | --- | --- | --- |
| `cond_id` | INT | No | Llave primaria | No |
| `nomb_cond` | NVARCHAR(60) | No | Nombres del conductor | **PII directa** |
| `apell_cond` | NVARCHAR(60) | No | Apellidos del conductor | **PII directa** |
| `tip_doc` | VARCHAR(3) | No | Tipo de documento (CC, CE, PPT, PA) | Cuasi-identificador |
| `num_doc_hash` | CHAR(64) | No | Documento como SHA-256 hexadecimal | **PII indirecta** |
| `fec_ingreso` | DATE | No | Fecha de ingreso a la empresa | No |
| `id_ciudad_base` | SMALLINT | No | Ciudad base (catálogo, S-06) | No |
| `tip_vehiculo` | NVARCHAR(20) | No | Vehículo en texto libre | No |
| `cod_zona_asignada` | INT | No | Zona asignada; referencia lógica a `GEO_ZONAS.id_zona` | No |
| `activo` | BIT | No | Conductor activo | No |
| `calific_promedio_acum` | DECIMAL(3,2) | Sí (no crítico) | Calificación acumulada, 1 a 5 | No |
| `fec_modificacion` | DATETIME2(0) | No | Última modificación (técnica) | No |

## TMS_ENVIOS — 2 000 000 filas — hecho transaccional

| Columna | Tipo | Nulo | Descripción | Sensible |
| --- | --- | --- | --- | --- |
| `id_envio` | BIGINT | No | Identificador del envío; sin unicidad en la fuente (A1, A2) | No |
| `id_remitente` | INT | No | Referencia a `CLI_REMITENTES` | No |
| `cond_id` | INT | No | Referencia a `OPE_CONDUCTORES` | No |
| `id_zona_destino` | INT | No | Referencia a `GEO_ZONAS` | No |
| `tip_paquete` | NVARCHAR(20) | No | Tipo de paquete | No |
| `peso_kg` | DECIMAL(7,3) | Sí (no crítico) | Peso | No |
| `fec_recepcion` | DATE | No | Fecha de recepción del pedido | No |
| `hra_recepcion` | TIME(0) | No | Hora de recepción (corte SLA 10:00) | No |
| `fec_entrega_programada` | DATETIME2(0) | No | Fecha y hora comprometidas | No |
| `fec_intento1` | DATE | Sí (estructural) | Fecha del primer intento | No |
| `hra_intento1` | TIME(0) | Sí (estructural) | Hora del primer intento | No |
| `resultado_intento1` | NVARCHAR(20) | Sí (estructural) | Exitoso o Fallido | No |
| `fec_intento2` | DATE | Sí (estructural) | Fecha del segundo intento | No |
| `hra_intento2` | TIME(0) | Sí (estructural) | Hora del segundo intento | No |
| `resultado_intento2` | NVARCHAR(20) | Sí (estructural) | Exitoso o Fallido | No |
| `fec_entrega_real` | DATETIME2(0) | Sí (estructural) | Fecha y hora de entrega | No |
| `estado_final` | NVARCHAR(30) | No | Entregado, Devuelto al remitente o En tránsito | No |
| `motivo_fallo_cod` | VARCHAR(20) | Sí (estructural) | Código de causa de fallo; admite valores sucios (A6) | No |
| `vr_declarado` | DECIMAL(14,2) | No | Valor declarado en COP | Sensible financiero |
| `fec_modificacion` | DATETIME2(0) | No | Última modificación (técnica) | No |

## GPS_RUTAS — 100 000 filas — hecho

| Columna | Tipo | Nulo | Descripción | Sensible |
| --- | --- | --- | --- | --- |
| `id_ruta` | INT | No | Llave primaria | No |
| `cond_id` | INT | No | Referencia a `OPE_CONDUCTORES` | No |
| `fec_ruta` | DATE | No | Día de la ruta (una por conductor y día, S-07) | No |
| `hra_inicio` | TIME(0) | No | Inicio de la ruta | No |
| `hra_fin` | TIME(0) | No | Fin de la ruta; admite valores menores al inicio (A9) | No |
| `km_recorridos` | DECIMAL(7,2) | No | Kilómetros; admite 0 (A9) | No |
| `num_paradas_plan` | SMALLINT | No | Paradas planeadas | No |
| `num_paradas_real` | SMALLINT | No | Paradas realizadas | No |
| `desviacion_ruta_km` | DECIMAL(7,2) | No | Kilómetros fuera de la ruta planeada | No |
| `consumo_combustible` | DECIMAL(7,2) | Sí (no crítico) | Litros; 0 en bicicletas | No |
| `fec_modificacion` | DATETIME2(0) | No | Última modificación (técnica) | No |

El recorrido de un conductor es un dato personal indirecto; en Gold solo se exponen métricas agregadas de la ruta.

## CAL_DESTINATARIOS — 300 000 filas — hecho

| Columna | Tipo | Nulo | Descripción | Sensible |
| --- | --- | --- | --- | --- |
| `id_calificacion` | INT | No | Llave primaria | No |
| `id_envio` | BIGINT | No | Referencia a `TMS_ENVIOS` (máximo una por envío, S-09) | No |
| `fec_calificacion` | DATETIME2(0) | No | Momento de la calificación | No |
| `puntaje_1_5` | TINYINT | No | Puntaje 1 a 5; admite 0, 6 y 99 (A8) | No |
| `comentario_texto` | NVARCHAR(500) | Sí (no crítico) | Comentario libre; puede contener teléfonos o correos (A11) | **Posible PII** |
| `canal_calificacion` | NVARCHAR(20) | Sí (no crítico) | App, SMS, Web, WhatsApp o Llamada | No |
| `fec_modificacion` | DATETIME2(0) | No | Última modificación (técnica) | No |

## DIR_NOVEDADES — 150 000 filas — hecho de eventos

| Columna | Tipo | Nulo | Descripción | Sensible |
| --- | --- | --- | --- | --- |
| `id_novedad` | INT | No | Llave primaria | No |
| `id_envio` | BIGINT | No | Referencia a `TMS_ENVIOS` | No |
| `fec_novedad` | DATETIME2(0) | No | Momento del evento; ordena la trazabilidad (R10) | No |
| `tip_novedad` | NVARCHAR(30) | No | Tipo de novedad (catálogo, S-06) | No |
| `desc_novedad` | NVARCHAR(500) | Sí (no crítico) | Descripción libre | **Posible PII** |
| `id_agente_registro` | INT | No | Empleado que registró la novedad | Identificador de empleado |
| `requiere_accion` | BIT | No | Requiere acción de servicio al cliente | No |
| `fec_modificacion` | DATETIME2(0) | No | Última modificación (técnica) | No |

## Relaciones lógicas

Ninguna se declara como llave foránea en la fuente (S-02); Silver las valida y envía los huérfanos a la tabla de errores.

| Padre → hijo | Columnas | Cardinalidad |
| --- | --- | --- |
| `CLI_REMITENTES` → `TMS_ENVIOS` | `id_remitente` | 1 a N |
| `OPE_CONDUCTORES` → `TMS_ENVIOS` | `cond_id` | 1 a N |
| `GEO_ZONAS` → `TMS_ENVIOS` | `id_zona` = `id_zona_destino` | 1 a N |
| `GEO_ZONAS` → `OPE_CONDUCTORES` | `id_zona` = `cod_zona_asignada` | 1 a N |
| `OPE_CONDUCTORES` → `GPS_RUTAS` | `cond_id` | 1 a N (una ruta por conductor y día) |
| `TMS_ENVIOS` → `CAL_DESTINATARIOS` | `id_envio` | 1 a 0..1 |
| `TMS_ENVIOS` → `DIR_NOVEDADES` | `id_envio` | 1 a N |
| `GPS_RUTAS` ↔ `TMS_ENVIOS` | (`cond_id`, `fec_ruta` = `fec_intento1`) | Unión lógica, sin llave directa (S-07) |

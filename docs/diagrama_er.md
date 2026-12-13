# Diagrama entidad-relación — base fuente `logitrack_source`

Modelo relacional de las 7 tablas generadas para el Escenario D (LogiTrack). Refleja el DDL de [`sql/02_create_tables.sql`](../sql/02_create_tables.sql); el detalle de cada columna está en el [diccionario de datos](diccionario_fuente.md).

![Diagrama ER de la base fuente](img/diagrama_er.png)

La fuente del diagrama es [`diagrama_er.mmd`](diagrama_er.mmd) (Mermaid), versionada como código.

## Cómo leer el diagrama

| Notación | Significado |
| --- | --- |
| `\|\|--o{` | Uno a muchos: un padre tiene cero o más hijos |
| `\|\|--o\|` | Uno a cero o uno: un envío tiene como máximo una calificación (S-09) |
| Línea punteada `}o..o{` | Relación lógica sin llave: las rutas se unen a los envíos por conductor y fecha del primer intento (S-07) |
| `PK` | Llave primaria declarada en la fuente |
| `FK` | Llave foránea **lógica**: no se declara en SQL Server (S-02); Silver la valida y envía los huérfanos a la tabla de errores |
| `id_envio` sin `PK` | `TMS_ENVIOS` no tiene restricción de unicidad para poder contener duplicados (A1) y reprocesos (A2) |

`id_ciudad` e `id_ciudad_base` apuntan al catálogo de 10 ciudades, que es un seed versionado (S-06) y no una tabla del sistema fuente.

## Grano y volumen

| Tabla | Tipo | Grano | Filas mínimas |
| --- | --- | --- | --- |
| `GEO_ZONAS` | Dimensión | Una zona | 300 |
| `CLI_REMITENTES` | Dimensión | Un remitente | 200 |
| `OPE_CONDUCTORES` | Dimensión | Un conductor | 500 |
| `TMS_ENVIOS` | Hecho transaccional | Un envío | 2 000 000 |
| `GPS_RUTAS` | Hecho | Una ruta (conductor y día) | 100 000 |
| `CAL_DESTINATARIOS` | Hecho | Una calificación | 300 000 |
| `DIR_NOVEDADES` | Hecho de eventos | Una novedad | 150 000 |

## Regenerar la imagen

La imagen `img/diagrama_er.png` se genera desde `diagrama_er.mmd` con [mermaid-cli](https://github.com/mermaid-js/mermaid-cli):

```powershell
npx -p @mermaid-js/mermaid-cli mmdc -i docs/diagrama_er.mmd -o docs/img/diagrama_er.png -b white -s 2
```

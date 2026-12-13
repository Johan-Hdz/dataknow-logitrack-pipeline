# seeds — catálogos de referencia (S-06)

Archivos CSV pequeños y versionados. **No son tablas del sistema fuente**: no se cargan en `logitrack_source` ni aparecen en el diagrama ER. Los usa el generador para producir valores coherentes y, en la Fase 3, Silver y Gold para traducir y estandarizar.

| Archivo | Para qué se usa | Requisito del enunciado que resuelve | Origen de los valores |
| --- | --- | --- | --- |
| `ciudades.csv` | Traducir `id_ciudad` e `id_ciudad_base` a nombre; ubicar los centroides de las zonas | `dim_zonas`: "enriquecer con nombre del municipio"; las 10 ciudades de LogiTrack | Ciudades: enunciado. Coordenadas: centros urbanos aproximados. `peso_operacion`: supuesto proporcional al tamaño de cada ciudad |
| `motivos_fallo.csv` | Traducir `motivo_fallo_cod` a descripción y detectar códigos fuera de catálogo (A6) | `fact_envios`: "estandarizar motivo_fallo_cod a descripción legible" | Causas y porcentajes 41/27/18/9/5: enunciado. Códigos: propios |
| `tipos_vehiculo.csv` | Mapear las variantes escritas en la fuente a la categoría controlada | `dim_conductores`: "estandarizar tip_vehiculo a catálogo controlado (Moto, Bicicleta, Van, Camion)" | Categorías: enunciado. Variantes: propias |
| `segmentos_cliente.csv` | Mapear las variantes de `tipo_cliente` al segmento de industria | `dim_remitentes`: "Ecommerce, Farmaceutico, Retail, Telecomunicaciones u Otro" | Segmentos: enunciado. Variantes: propias |
| `tipos_novedad.csv` | Valores de `tip_novedad` e identificación del evento de devolución | `fact_trazabilidad_envio` (R10): línea de tiempo con la devolución al remitente | Propios: el enunciado no define los tipos |

Los pesos de cada catálogo suman 1.0. `DEV_REM` tiene peso 0 porque no se sortea: el generador la asigna a los envíos devueltos (`envios.prob_novedad_devolucion` en `config.yaml`).

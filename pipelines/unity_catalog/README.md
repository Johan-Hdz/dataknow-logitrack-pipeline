# Unity Catalog

Gobierno de los datos en Databricks. Los objetos los crea Terraform ([`infra/unity_catalog.tf`](../../infra/unity_catalog.tf)); aquí está el notebook que los valida.

| Objeto | Nombre (dev) | Qué es |
| --- | --- | --- |
| Credencial de almacenamiento | `cred_datalake_dev` | Identidad administrada del Access Connector `dbac-dataknow-dev-cus` |
| Ubicaciones externas | `el_bronze_dev` (solo lectura), `el_silver_dev`, `el_gold_dev`, `el_operaciones_dev` | Un contenedor del Data Lake cada una |
| Catálogo | `logitrack_dev` | Almacenamiento administrado por defecto en `operaciones/unity_catalog/` |
| Esquemas | `bronze`, `silver`, `gold`, `operaciones` | `silver` y `gold` guardan sus tablas en su propio contenedor; `operaciones` en `operaciones/tablas/` |
| Clúster | `dev-dataknow-dev-cus` | Nodo único, acceso dedicado, se apaga a los 20 min sin uso |

Permisos efectivos: el Access Connector solo **lee** `bronze` y escribe `silver`, `gold` y `operaciones` (roles por contenedor en [`infra/roles.tf`](../../infra/roles.tf)). La ubicación de Bronze además es de solo lectura en Unity Catalog: dos controles independientes.

## Validación

`validar_unity_catalog.py` se despliega en `/Shared/dataknow/unity_catalog/validar_unity_catalog`. Ejecutarlo en el clúster de desarrollo comprueba:

1. Las 4 ubicaciones externas del entorno y Bronze de solo lectura.
2. Lectura del Parquet de Bronze: filas por tabla iguales a la suma de los logs de ingesta de Data Factory.
3. Escritura en Bronze bloqueada.
4. Una tabla administrada de `silver` se guarda en el contenedor `silver`.

Termina con error si alguna comprobación falla.

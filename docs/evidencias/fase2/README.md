# Evidencias — Fase 2: infraestructura como código

Despliegue del entorno `dev` en Microsoft Azure (`centralus`) con Terraform, ejecutado el 2026-12-13. El entorno `prod` se validó con `plan`, sin `apply`.

## Entregables y dónde están

| Entregable del enunciado | Ubicación | Evidencia |
| --- | --- | --- |
| Código IaC completo en `/infra` con README de instrucciones de despliegue | [`infra/`](../../../infra/) e [`infra/README.md`](../../../infra/README.md) | El propio código; despliegue reproducible en 7 pasos |
| Evidencia del despliegue exitoso (portal o terminal con el resultado del `apply`) | Esta carpeta | Capturas 01 a 07 (secciones 1 a 7) |
| Lista de recursos creados con nombre, región y propósito | [`docs/recursos_azure.md`](../../recursos_azure.md) | Respaldada por las capturas 02 |
| Archivo de variables separado del código, sin credenciales | [`infra/variables.tf`](../../../infra/variables.tf), [`envs/dev.tfvars.example`](../../../infra/envs/dev.tfvars.example) y [`envs/prod.tfvars.example`](../../../infra/envs/prod.tfvars.example) | Los `.tfvars` reales están en `.gitignore`; no hay contraseñas porque todo usa Entra ID |

Las capturas del entregable 2 van numeradas del 01 al 07. Los archivos de texto `01_verificacion_suscripcion.txt`, `02_backend_remoto.txt` y `17_plan_prod.txt` respaldan los estándares obligatorios de la IaC (última sección) y conservan el número del paso en que se generaron.

## 1. Resultado del `apply`

`apply` con 0 recursos agregados, cambiados o destruidos: la infraestructura en Azure coincide exactamente con el código (idempotencia).

![Resultado del apply](01_apply_dev.png)

Outputs que consumen los scripts del pipeline (`terraform output`), entre ellos el inventario `recursos` con nombre e id de cada recurso.

![Outputs de Terraform](01_outputs_dev.png)

## 2. Recursos desplegados en el grupo `rg-dataknow-dev-cus`

Los 9 recursos del entorno en Central US (el Action Group es global): Data Factory, Action Group, Access Connector, Databricks, Key Vault, Log Analytics, base de datos SQL, servidor SQL y cuenta de almacenamiento.

![Grupo de recursos, parte 1](02_grupo_recursos_1.png)

![Grupo de recursos, parte 2](02_grupo_recursos_2.png)

## 3. Data Lake con las capas Medallion

Contenedores `bronze`, `silver`, `gold` y `operaciones` en la cuenta ADLS Gen2 `stdataknowdevcus8u4p`, todos privados. `$logs` lo crea Azure Storage para sus registros y no forma parte de la solución.

![Contenedores del Data Lake](03_datalake_contenedores.png)

## 4. Carga de la fuente en Azure SQL

`load.py --destino azure` con un token de Entra ID: las 7 tablas en `OK` (filas leídas = filas en la base), 2 563 000 filas en 586 s.

![Carga en Azure SQL](04_carga_azure.png)

## 5. Verificación en la nube

`COUNT_BIG(*)` por tabla ejecutado en el Editor de consultas del portal sobre `logitrack_source`.

| Tabla | Filas | Mínimo del enunciado |
| --- | ---: | ---: |
| GEO_ZONAS | 300 | 300 |
| CLI_REMITENTES | 200 | 200 |
| OPE_CONDUCTORES | 500 | 500 |
| TMS_ENVIOS | 2 012 000 | 2 000 000 |
| GPS_RUTAS | 100 000 | 100 000 |
| CAL_DESTINATARIOS | 300 000 | 300 000 |
| DIR_NOVEDADES | 150 000 | 150 000 |

![Verificación en Azure SQL](05_verificacion_azure.png)

## 6. Validación del motor de procesamiento (A3)

[`06_validacion_databricks.txt`](06_validacion_databricks.txt), generado por `infra/scripts/validar_databricks.ps1`: el workspace ofrece `Standard_D4ds_v4` y un clúster de nodo único con Databricks Runtime 18 LTS llegó a `RUNNING` en 363 s. Resultado: **CUMPLE**.

## 7. Clúster ejecutado en Databricks

Registro de eventos del clúster `validacion-a3`: `CREATING`, `RUNNING` (release 18.3.11) y `TERMINATING`.

![Event log del clúster](07_databricks_cluster.png)

## Estándares obligatorios de la IaC

| Estándar del enunciado | Evidencia |
| --- | --- |
| Sin credenciales en el código: secretos desde el gestor de la plataforma | Storage sin llaves compartidas, SQL solo con Entra ID, Key Vault con RBAC e identidades administradas (ver `infra/README.md`, sección Seguridad); `gitleaks` en cada commit |
| Variables de nombre, región, entorno y tamaño parametrizadas y documentadas | `infra/variables.tf` (24 variables con descripción y validación) y la tabla de variables de `infra/README.md` |
| Estado en backend remoto, nunca en el repositorio | [`02_backend_remoto.txt`](02_backend_remoto.txt): cuenta `sttfdataknow3911` con versionado, borrado suave, bloqueo y sin llaves; `*.tfstate` en `.gitignore` y ausente del historial de Git |
| Al menos dos entornos | [`17_plan_prod.txt`](17_plan_prod.txt): `prod` con su propio estado y variables, 32 recursos planeados |
| Outputs con nombres, URLs o ids de los recursos | Captura 01 y sección Outputs de `infra/README.md` |
| Región (desviación de la guía) | [`01_verificacion_suscripcion.txt`](01_verificacion_suscripcion.txt): la suscripción no permite East US y en `southcentralus` no hay VMs x86 de 4 vCPU; se usa `centralus` |

## Cómo reproducirlo

```powershell
.\infra\bootstrap\00_verificar_suscripcion.ps1
.\infra\bootstrap\01_crear_backend.ps1
.\infra\tf.ps1 dev plan
.\infra\tf.ps1 dev apply
python data-generation/load.py --destino azure --crear-tablas
.\infra\scripts\validar_databricks.ps1
.\infra\tf.ps1 prod plan
.\infra\scripts\resumen_plan.ps1 -Entorno prod
```

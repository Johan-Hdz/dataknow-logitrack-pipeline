# Paso 3.7 — Unity Catalog: gobierno de Silver y Gold en Databricks.
#
# El workspace se habilitó para Unity Catalog de forma automática (metastore regional sin
# administrador). En ese caso los administradores del workspace tienen CREATE STORAGE CREDENTIAL,
# CREATE EXTERNAL LOCATION y CREATE CATALOG sobre el metastore: quien despliega (Owner del
# workspace, administrador al entrar por primera vez) crea todo con su sesión de Azure CLI.
#
# Cadena de acceso: Access Connector (identidad administrada, roles por contenedor en roles.tf)
#   → credencial de almacenamiento → ubicaciones externas por contenedor → catálogo y esquemas.

locals {
  uc_activo = var.unity_catalog_habilitado ? 1 : 0

  # abfss://<contenedor>@<cuenta>.dfs.core.windows.net/
  uc_rutas = {
    for c in var.datalake_contenedores :
    c => "abfss://${c}@${azurerm_storage_account.datalake.name}.dfs.core.windows.net/"
  }

  # El metastore es regional: dev y prod lo compartirían. El entorno va en los nombres.
  uc_catalogo = "logitrack_${var.entorno}"
}

resource "databricks_storage_credential" "datalake" {
  count = local.uc_activo

  name    = "cred_datalake_${var.entorno}"
  comment = "Identidad administrada del Access Connector ${azurerm_databricks_access_connector.datalake.name}; roles por contenedor en infra/roles.tf."

  azure_managed_identity {
    access_connector_id = azurerm_databricks_access_connector.datalake.id
  }

  depends_on = [azurerm_role_assignment.contenedores, azurerm_role_assignment.dbx_delegador]
}

# Una ubicación por contenedor. Bronze es de solo lectura: lo escribe Data Factory y
# Databricks solo lo lee (el Access Connector tiene Storage Blob Data Reader sobre bronze).
resource "databricks_external_location" "contenedores" {
  for_each = local.uc_activo == 1 ? local.uc_rutas : {}

  name            = "el_${each.key}_${var.entorno}"
  url             = each.value
  credential_name = databricks_storage_credential.datalake[0].name
  read_only       = each.key == "bronze"
  comment         = each.key == "bronze" ? "Bronze (Parquet de Data Factory): solo lectura." : "Contenedor ${each.key}: lectura y escritura."
}

# Catálogo del entorno. Su almacenamiento administrado por defecto va a operaciones/unity_catalog/;
# Silver y Gold definen el suyo en su propio contenedor.
resource "databricks_catalog" "logitrack" {
  count = local.uc_activo

  name         = local.uc_catalogo
  comment      = "LogiTrack S.A.S. (${var.entorno}): capas Medallion y tablas de operación."
  storage_root = "${local.uc_rutas["operaciones"]}unity_catalog/"

  properties = {
    proyecto = "dataknow-logitrack"
    entorno  = var.entorno
  }

  depends_on = [databricks_external_location.contenedores]
}

locals {
  uc_esquemas = {
    bronze      = { ruta = null, comentario = "Tablas externas de solo lectura sobre el Parquet de Bronze." }
    silver      = { ruta = local.uc_rutas["silver"], comentario = "Datos limpios, tipados, deduplicados y con PII enmascarada (Delta)." }
    gold        = { ruta = local.uc_rutas["gold"], comentario = "Modelo dimensional, reglas de negocio y KPIs (Delta); capa del Analista." }
    operaciones = { ruta = "${local.uc_rutas["operaciones"]}tablas/", comentario = "Reportes de calidad, errores de Silver y Gold y pruebas de calidad (Delta)." }
  }
}

resource "databricks_schema" "capas" {
  for_each = local.uc_activo == 1 ? local.uc_esquemas : {}

  catalog_name = databricks_catalog.logitrack[0].name
  name         = each.key
  comment      = each.value.comentario
  storage_root = each.value.ruta
}

# ---------------------------------------------------------------------------------------------
# Clúster de desarrollo (nodo único) para validar Unity Catalog y desarrollar Silver y Gold.
# Las ejecuciones programadas (Fase 4) usan clústeres de trabajo, no este.
# ---------------------------------------------------------------------------------------------

data "databricks_spark_version" "lts" {
  count = local.uc_activo

  long_term_support = true
}

data "databricks_current_user" "actual" {
  count = local.uc_activo
}

resource "databricks_cluster" "desarrollo" {
  count = local.uc_activo

  cluster_name            = "dev-${local.base}"
  spark_version           = data.databricks_spark_version.lts[0].id
  node_type_id            = var.databricks_tipo_nodo
  num_workers             = 0
  autotermination_minutes = 20

  # Acceso dedicado a un usuario: compatible con Unity Catalog en un clúster de nodo único
  data_security_mode = "SINGLE_USER"
  single_user_name   = data.databricks_current_user.actual[0].user_name

  spark_conf = {
    "spark.databricks.cluster.profile" = "singleNode"
    "spark.master"                     = "local[*]"
    # Las marcas de tiempo de negocio son de Bogotá (S-05)
    "spark.sql.session.timeZone" = "America/Bogota"
  }

  custom_tags = {
    ResourceClass = "SingleNode"
    proyecto      = "dataknow-logitrack"
    entorno       = var.entorno
  }
}

# Notebook de validación de Unity Catalog (se despliega desde el repositorio)
resource "databricks_notebook" "validar_unity_catalog" {
  count = local.uc_activo

  path   = "/Shared/dataknow/unity_catalog/validar_unity_catalog"
  source = "${path.module}/../pipelines/unity_catalog/validar_unity_catalog.py"
}

# Fase 4 — Orquestación: identidad y permisos de Data Factory en Databricks, jobs serverless,
# pipelines del DAG y disparador diario.
#
# Cadena: disparador 02:00 → pl_maestro_logitrack → pl_tarea_bronze / pl_tarea_databricks
#   → pl_bronze_ingesta / jobs de Databricks (con la identidad administrada de Data Factory).

# ---------------------------------------------------------------------------------------------
# Paso 4.1 — Identidad de Data Factory en Databricks y Unity Catalog (mínimo privilegio)
# ---------------------------------------------------------------------------------------------

# Databricks identifica una identidad administrada por su client id; azurerm solo expone el
# principal id. Se lee de Azure Resource Manager: no requiere permisos en Microsoft Graph.
data "azapi_resource" "identidad_data_factory" {
  type                   = "Microsoft.ManagedIdentity/identities@2023-01-31"
  name                   = "default"
  parent_id              = azurerm_data_factory.principal.id
  response_export_values = ["properties.clientId"]
}

resource "databricks_service_principal" "data_factory" {
  count = local.uc_activo

  application_id = data.azapi_resource.identidad_data_factory.output.properties.clientId
  display_name   = azurerm_data_factory.principal.name

  # Si Data Factory ya entró al workspace, Databricks lo registró solo: se adopta en vez de fallar
  force = true
}

locals {
  adf_principal = try(databricks_service_principal.data_factory[0].application_id, null)

  # Lo que usan los notebooks y nada más. MANAGE: CREATE OR REPLACE TABLE sobre una tabla de otro
  # dueño (las de la Fase 3 son de quien desplegó) lo exige además de CREATE TABLE. Sobre el
  # esquema bronze no recibe nada: Bronze se lee por su ubicación externa.
  adf_privilegios_esquema = ["USE_SCHEMA", "SELECT", "MODIFY", "CREATE_TABLE", "MANAGE"]
  adf_privilegios_ubicacion = {
    bronze      = ["READ_FILES"]
    operaciones = ["READ_FILES", "WRITE_FILES"]
  }
}

# databricks_grant (singular) administra solo los permisos de esta identidad; databricks_grants
# reemplazaría los de todas las demás, incluidos los roles de la Fase 5.
resource "databricks_grant" "adf_catalogo" {
  count = local.uc_activo

  catalog    = databricks_catalog.logitrack[0].name
  principal  = local.adf_principal
  privileges = ["USE_CATALOG"]
}

resource "databricks_grant" "adf_esquemas" {
  for_each = local.uc_activo == 1 ? toset(["silver", "gold", "operaciones"]) : toset([])

  schema     = databricks_schema.capas[each.key].id
  principal  = local.adf_principal
  privileges = local.adf_privilegios_esquema
}

resource "databricks_grant" "adf_ubicaciones" {
  for_each = { for k, v in local.adf_privilegios_ubicacion : k => v if local.uc_activo == 1 }

  external_location = databricks_external_location.contenedores[each.key].id
  principal         = local.adf_principal
  privileges        = each.value
}

# Las tablas que cree el pipeline serán de Data Factory. Ser dueño del catálogo no da lectura
# sobre ellas, así que quien despliega (Ingeniero de Datos) la recibe de forma explícita.
resource "databricks_grant" "ingeniero_catalogo" {
  count = local.uc_activo

  catalog    = databricks_catalog.logitrack[0].name
  principal  = data.databricks_current_user.actual[0].user_name
  privileges = ["USE_CATALOG", "USE_SCHEMA", "SELECT", "MODIFY", "CREATE_TABLE", "MANAGE"]
}

# Clave HMAC de Silver: solo lectura
resource "databricks_secret_acl" "adf_secretos" {
  count = local.uc_activo

  scope      = databricks_secret_scope.pipeline[0].name
  principal  = local.adf_principal
  permission = "READ"
}

# ---------------------------------------------------------------------------------------------
# Paso 4.3 — Notebooks de operación y jobs de Databricks (cómputo serverless)
# ---------------------------------------------------------------------------------------------

# La carpeta se crea antes que los notebooks: con tres en paralelo, uno podía llegar antes de que
# existiera ("The parent folder does not exist")
resource "databricks_directory" "operacion" {
  count = local.uc_activo

  path = "/Shared/dataknow/operacion"
}

resource "databricks_notebook" "operacion" {
  for_each = local.uc_activo == 1 ? toset(["utilidades", "validar_volumen", "resumen_ejecucion"]) : toset([])

  path   = "${databricks_directory.operacion[0].path}/${each.key}"
  source = "${path.module}/../pipelines/operacion/${each.key}.py"
}

locals {
  # Tiempo máximo por tarea según el volumen: Silver procesa 2,5 M de filas; las de operación, pocas
  jobs_pipeline = local.uc_activo == 1 ? {
    validar_volumen = { notebook = databricks_notebook.operacion["validar_volumen"].path, minutos = 15 }
    silver          = { notebook = databricks_notebook.silver[0].path, minutos = 60 }
    gold            = { notebook = databricks_notebook.gold[0].path, minutos = 30 }
    pruebas_calidad = { notebook = databricks_notebook.pruebas_calidad[0].path, minutos = 15 }
    resumen         = { notebook = databricks_notebook.operacion["resumen_ejecucion"].path, minutos = 15 }
  } : {}
}

# Sin bloque de clúster, la tarea corre en cómputo serverless: arranca en segundos, no usa la cuota
# de 6 vCPU y no depende del clúster de desarrollo, que está dedicado a un usuario.
resource "databricks_job" "pipeline" {
  for_each = local.jobs_pipeline

  name                = "job_${each.key}_${var.entorno}"
  description         = "Fase 4: lo ejecuta pl_maestro_logitrack de Data Factory."
  timeout_seconds     = each.value.minutos * 60
  max_concurrent_runs = 1

  task {
    task_key = each.key

    notebook_task {
      notebook_path = each.value.notebook
      source        = "WORKSPACE"
    }
  }

  # Cada parámetro llega al notebook como widget; "-" significa "sin valor"
  dynamic "parameter" {
    for_each = { entorno = var.entorno, id_lote = "-", inicio_utc = "-", simular_fallo = "-" }
    content {
      name    = parameter.key
      default = parameter.value
    }
  }

  tags = {
    proyecto = "dataknow-logitrack"
    entorno  = var.entorno
  }

  depends_on = [databricks_notebook.operacion]
}

# Data Factory es dueño de los jobs: puede lanzarlos y, como "Run as" sigue al dueño, se ejecutan
# con su identidad y sus permisos, no con los de la persona que desplegó.
resource "databricks_permissions" "jobs_pipeline" {
  for_each = databricks_job.pipeline

  job_id = each.value.id

  access_control {
    service_principal_name = local.adf_principal
    permission_level       = "IS_OWNER"
  }
}

# ---------------------------------------------------------------------------------------------
# Paso 4.4 — Conexión a Databricks y pipelines del DAG
# ---------------------------------------------------------------------------------------------

# Sin clúster en la conexión: el cómputo lo define cada job
resource "azapi_resource" "databricks" {
  count = local.uc_activo

  type      = "Microsoft.DataFactory/factories/linkedservices@2018-06-01"
  name      = "ls_databricks"
  parent_id = azurerm_data_factory.principal.id

  schema_validation_enabled = false

  body = {
    properties = {
      type        = "AzureDatabricks"
      description = "Workspace de Databricks con la identidad administrada de Data Factory; ejecuta los jobs del pipeline."
      annotations = ["fase4", "orquestacion"]
      typeProperties = {
        domain              = "https://${azurerm_databricks_workspace.principal.workspace_url}"
        authentication      = "MSI"
        workspaceResourceId = azurerm_databricks_workspace.principal.id
      }
    }
  }

  depends_on = [azurerm_role_assignment.adf_databricks]
}

locals {
  orquestacion_dir = "${path.module}/../orchestration/pipelines"

  pipelines_tarea = {
    for nombre in ["pl_tarea_bronze", "pl_tarea_databricks"] :
    nombre => jsondecode(file("${local.orquestacion_dir}/${nombre}.json"))
    if local.uc_activo == 1
  }

  # El maestro lleva marcadores ${job_...}: el id de cada job solo se conoce al desplegar
  pipeline_maestro = local.uc_activo == 1 ? jsondecode(templatefile(
    "${local.orquestacion_dir}/pl_maestro_logitrack.json",
    { for nombre, job in databricks_job.pipeline : "job_${nombre}" => job.id }
  )) : null
}

resource "azapi_resource" "pipelines_tarea" {
  for_each = local.pipelines_tarea

  type      = "Microsoft.DataFactory/factories/pipelines@2018-06-01"
  name      = each.key
  parent_id = azurerm_data_factory.principal.id

  schema_validation_enabled = false

  body = {
    properties = each.value.properties
  }

  depends_on = [azapi_resource.pipeline_bronze, azapi_resource.databricks]
}

resource "azapi_resource" "pipeline_maestro" {
  count = local.uc_activo

  type      = "Microsoft.DataFactory/factories/pipelines@2018-06-01"
  name      = "pl_maestro_logitrack"
  parent_id = azurerm_data_factory.principal.id

  schema_validation_enabled = false

  body = {
    properties = local.pipeline_maestro.properties
  }

  depends_on = [azapi_resource.pipelines_tarea, databricks_permissions.jobs_pipeline]
}

# ---------------------------------------------------------------------------------------------
# Paso 4.5 — Disparador diario a las 02:00 de Bogotá (S-05)
# ---------------------------------------------------------------------------------------------

resource "azapi_resource" "disparador_diario" {
  count = local.uc_activo

  type      = "Microsoft.DataFactory/factories/triggers@2018-06-01"
  name      = "tr_diario_0200_bogota"
  parent_id = azurerm_data_factory.principal.id

  schema_validation_enabled = false

  body = {
    properties = {
      type        = "ScheduleTrigger"
      description = "Todos los días a las 02:00 America/Bogota (UTC-5, sin horario de verano)."
      annotations = ["fase4", "orquestacion"]
      pipelines = [{
        pipelineReference = { referenceName = "pl_maestro_logitrack", type = "PipelineReference" }
      }]
      typeProperties = {
        recurrence = {
          frequency = "Day"
          interval  = 1
          startTime = "2026-12-15T00:00:00"
          timeZone  = "SA Pacific Standard Time" # America/Bogota en Windows
          schedule  = { hours = [2], minutes = [0] }
        }
      }
    }
  }

  depends_on = [azapi_resource.pipeline_maestro]
}

# Un disparador se crea detenido; iniciarlo o detenerlo es una acción aparte de la API
resource "azapi_resource_action" "estado_disparador" {
  count = local.uc_activo

  type        = "Microsoft.DataFactory/factories/triggers@2018-06-01"
  resource_id = azapi_resource.disparador_diario[0].id
  action      = var.disparador_activo ? "start" : "stop"
  method      = "POST"
}

# Azure no permite borrar un disparador iniciado: al destruir, primero se detiene
resource "azapi_resource_action" "detener_al_destruir" {
  count = local.uc_activo

  type        = "Microsoft.DataFactory/factories/triggers@2018-06-01"
  resource_id = azapi_resource.disparador_diario[0].id
  action      = "stop"
  method      = "POST"
  when        = "destroy"
}

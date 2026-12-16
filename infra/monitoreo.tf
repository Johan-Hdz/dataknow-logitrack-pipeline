# Paso 4.6 — Correos (fallo, resumen diario y anomalía de volumen) y tablero de ejecuciones.
#
# Data Factory envía sus ejecuciones a Log Analytics (diagnosticos.tf). Tres reglas consultan esos
# registros y usan el Action Group de la Fase 2. No hace falta un conector de correo con sesión
# personal (Logic Apps con Outlook) ni otro servicio, y la alerta de fallo funciona aunque el
# pipeline o Databricks estén caídos, porque la evalúa Azure Monitor.

locals {
  monitoreo_dir = "${path.module}/../orchestration/monitoreo"

  # Cada dimensión es un dato visible en el correo. Azure Monitor admite seis por regla.
  alertas_pipeline = {
    fallo = {
      titulo      = "LogiTrack: FALLO del pipeline"
      descripcion = "Una tarea de pl_maestro_logitrack falló después de sus reintentos. Detalle por tarea en operaciones.err_pipeline."
      severidad   = 1
      consulta    = "alerta_fallo.kql"
      dimensiones = ["DAG", "Capa", "Tarea", "Fecha_hora_fallo", "Mensaje_error", "Lote"]
    }
    volumen = {
      titulo      = "LogiTrack: ANOMALÍA de volumen en Bronze"
      descripcion = "El lote difiere más de 30 % del promedio de las últimas 7 ejecuciones. El pipeline continúa; revisar la fuente."
      severidad   = 2
      consulta    = "alerta_volumen.kql"
      dimensiones = ["Lote", "Fecha_hora", "Registros_lote", "Promedio_previo", "Desviacion", "Ejecuciones_previas"]
    }
    resumen = {
      titulo      = "LogiTrack: resumen diario, ejecución EXITOSA"
      descripcion = "pl_maestro_logitrack terminó correctamente. Historial en operaciones.ejecuciones_pipeline."
      severidad   = 4
      consulta    = "resumen_diario.kql"
      dimensiones = ["Ejecucion", "Registros", "Duracion", "Rechazados", "Pruebas", "Alertas_calidad"]
    }
  }
}

resource "azurerm_monitor_scheduled_query_rules_alert_v2" "pipeline" {
  for_each = local.alertas_pipeline

  name                = "alr-${local.base}-${each.key}"
  display_name        = each.value.titulo
  description         = each.value.descripcion
  resource_group_name = azurerm_resource_group.principal.name
  location            = azurerm_resource_group.principal.location
  scopes              = [azurerm_log_analytics_workspace.principal.id]
  severity            = each.value.severidad

  # Se evalúa cada 5 minutos sobre la última hora: los registros de Data Factory pueden tardar varios
  # minutos en llegar y una ventana igual a la frecuencia los perdería.
  evaluation_frequency = var.alertas_frecuencia
  window_duration      = "PT1H"

  # Un correo por evento: cada lote es una combinación de dimensiones distinta, y silenciarla
  # durante más tiempo que la ventana evita que el mismo registro avise de nuevo.
  auto_mitigation_enabled           = false
  mute_actions_after_alert_duration = "PT2H"

  # En un entorno nuevo las tablas ADF* no existen hasta la primera ejecución
  skip_query_validation = true

  criteria {
    query                   = file("${local.monitoreo_dir}/${each.value.consulta}")
    time_aggregation_method = "Count"
    operator                = "GreaterThan"
    threshold               = 0

    dynamic "dimension" {
      for_each = each.value.dimensiones
      content {
        name     = dimension.value
        operator = "Include"
        values   = ["*"]
      }
    }

    failing_periods {
      minimum_failing_periods_to_trigger_alert = 1
      number_of_evaluation_periods             = 1
    }
  }

  action {
    action_groups = [azurerm_monitor_action_group.principal.id]
  }

  tags = local.etiquetas

  depends_on = [azurerm_monitor_diagnostic_setting.data_factory]
}

# ---------------------------------------------------------------------------------------------
# Tablero (libro de Azure Monitor): historial visible en el portal, sin abrir el código
# ---------------------------------------------------------------------------------------------

locals {
  tablero_secciones = [
    { titulo = "Ejecuciones del pipeline maestro", consulta = "tablero_ejecuciones.kql", visual = "table" },
    { titulo = "Estado de cada tarea por ejecución", consulta = "tablero_tareas.kql", visual = "table" },
    { titulo = "Registros por capa", consulta = "tablero_registros.kql", visual = "table" },
    { titulo = "Intentos por tarea (reintentos con espera exponencial)", consulta = "tablero_intentos.kql", visual = "table" },
    { titulo = "Fallos definitivos", consulta = "alerta_fallo.kql", visual = "table" },
  ]

  formato_estado = {
    columnMatch = "Estado"
    formatter   = 18
    formatOptions = {
      thresholdsOptions = "icons"
      thresholdsGrid = [
        { operator = "==", thresholdValue = "Succeeded", representation = "success", text = "Correcto" },
        { operator = "==", thresholdValue = "Failed", representation = "4", text = "Error" },
        { operator = "==", thresholdValue = "Cancelled", representation = "cancelled", text = "Cancelado" },
        { operator = "Default", thresholdValue = null, representation = "pending", text = "En curso" },
      ]
    }
  }
}

resource "random_uuid" "tablero" {}

resource "azurerm_application_insights_workbook" "pipeline" {
  name                = random_uuid.tablero.result
  display_name        = "LogiTrack - Monitoreo del pipeline (${var.entorno})"
  resource_group_name = azurerm_resource_group.principal.name
  location            = azurerm_resource_group.principal.location
  source_id           = lower(azurerm_log_analytics_workspace.principal.id)
  category            = "workbook"

  data_json = jsonencode({
    version = "Notebook/1.0"
    items = concat(
      [
        {
          type    = 1
          name    = "titulo"
          content = { json = "# LogiTrack: monitoreo del pipeline\nEjecuciones de `pl_maestro_logitrack` (Data Factory). Horas de Bogotá. Los registros tardan unos minutos en aparecer." }
        },
        {
          type = 9
          name = "parametros"
          content = {
            version                 = "KqlParameterItem/1.0"
            crossComponentResources = [azurerm_log_analytics_workspace.principal.id]
            style                   = "pills"
            queryType               = 0
            resourceType            = "microsoft.operationalinsights/workspaces"
            parameters = [{
              id         = "0d6f4a5e-52a4-4b1c-9c0e-4f2f6c1b7a10"
              version    = "KqlParameterItem/1.0"
              name       = "Periodo"
              type       = 4
              isRequired = true
              value      = { durationMs = 604800000 }
              typeSettings = {
                selectableValues = [
                  { durationMs = 86400000 },
                  { durationMs = 604800000 },
                  { durationMs = 2592000000 },
                ]
              }
            }]
          }
        },
      ],
      [
        for i, s in local.tablero_secciones : {
          type = 3
          name = "seccion-${i}"
          content = {
            version                  = "KqlItem/1.0"
            title                    = s.titulo
            query                    = file("${local.monitoreo_dir}/${s.consulta}")
            size                     = 0
            timeContextFromParameter = "Periodo"
            showExportToExcel        = true
            queryType                = 0
            resourceType             = "microsoft.operationalinsights/workspaces"
            crossComponentResources  = [azurerm_log_analytics_workspace.principal.id]
            visualization            = s.visual
            noDataMessage            = "Sin datos en el periodo"
            gridSettings             = { formatters = [local.formato_estado] }
          }
        }
      ]
    )
    fallbackResourceIds = [azurerm_log_analytics_workspace.principal.id]
    "$schema"           = "https://github.com/Microsoft/Application-Insights-Workbooks/blob/master/schema/workbook.json"
  })

  tags = local.etiquetas
}

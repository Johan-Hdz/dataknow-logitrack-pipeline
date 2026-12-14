# Paso 2.9 — Registros de Data Factory y Databricks hacia Log Analytics.
# Las categorías se leen de Azure para no fijar nombres que cambian entre versiones del servicio.

data "azurerm_monitor_diagnostic_categories" "data_factory" {
  resource_id = azurerm_data_factory.principal.id
}

data "azurerm_monitor_diagnostic_categories" "databricks" {
  resource_id = azurerm_databricks_workspace.principal.id
}

# Ejecuciones de pipelines, actividades y disparadores: base del monitoreo y las alertas de la Fase 4
resource "azurerm_monitor_diagnostic_setting" "data_factory" {
  name                           = "diag-a-log-analytics"
  target_resource_id             = azurerm_data_factory.principal.id
  log_analytics_workspace_id     = azurerm_log_analytics_workspace.principal.id
  log_analytics_destination_type = "Dedicated"

  dynamic "enabled_log" {
    for_each = toset([for c in data.azurerm_monitor_diagnostic_categories.data_factory.log_category_types : c if contains(["PipelineRuns", "ActivityRuns", "TriggerRuns"], c)])
    content {
      category = enabled_log.value
    }
  }

  enabled_metric {
    category = "AllMetrics"
  }
}

# Auditoría de Databricks: trabajos, clústeres, accesos y Unity Catalog
resource "azurerm_monitor_diagnostic_setting" "databricks" {
  name                       = "diag-a-log-analytics"
  target_resource_id         = azurerm_databricks_workspace.principal.id
  log_analytics_workspace_id = azurerm_log_analytics_workspace.principal.id

  dynamic "enabled_log" {
    for_each = toset(data.azurerm_monitor_diagnostic_categories.databricks.log_category_types)
    content {
      category = enabled_log.value
    }
  }
}

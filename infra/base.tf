# Paso 2.4 — Base y monitoreo: grupo de recursos, Log Analytics, Action Group y presupuesto

data "azurerm_subscription" "actual" {}

# Todos los recursos de la solución de un entorno viven en este grupo
resource "azurerm_resource_group" "principal" {
  name     = "rg-${local.base}"
  location = var.region
  tags     = local.etiquetas
}

# Destino central de registros: diagnósticos de Storage, Key Vault, SQL, Data Factory y Databricks
resource "azurerm_log_analytics_workspace" "principal" {
  name                = "log-${local.base}"
  location            = azurerm_resource_group.principal.location
  resource_group_name = azurerm_resource_group.principal.name
  sku                 = "PerGB2018"
  retention_in_days   = var.log_retencion_dias
  daily_quota_gb      = var.log_cuota_diaria_gb

  # Solo se consulta y se escribe con Entra ID, sin llaves del workspace
  local_authentication_enabled = false

  tags = local.etiquetas
}

# Destinatarios de las alertas: fallos del pipeline (Fase 4), anomalías de volumen (Fase 5) y presupuesto
resource "azurerm_monitor_action_group" "principal" {
  name                = "ag-${local.base}"
  resource_group_name = azurerm_resource_group.principal.name
  short_name          = "dk-${var.entorno}"

  email_receiver {
    name          = "ingeniero-datos"
    email_address = var.correo_alertas
    # Esquema común: todas las alertas llegan con el mismo formato (recurso, regla, hora y detalle)
    use_common_alert_schema = true
  }

  tags = local.etiquetas
}

# Presupuesto de toda la suscripción: también cubre las VMs de Databricks, que Azure crea
# en un grupo de recursos administrado fuera de rg-dataknow-<entorno>
resource "azurerm_consumption_budget_subscription" "mensual" {
  count = var.gestionar_presupuesto_suscripcion ? 1 : 0

  name            = "budget-${var.proyecto}-suscripcion"
  subscription_id = data.azurerm_subscription.actual.id
  amount          = var.presupuesto_mensual_usd
  time_grain      = "Monthly"

  time_period {
    start_date = var.presupuesto_fecha_inicio
  }

  # Umbrales de la guía (50 % y 80 % del gasto real) más un aviso si el pronóstico supera el 100 %
  dynamic "notification" {
    for_each = {
      real_50       = { umbral = 50, tipo = "Actual" }
      real_80       = { umbral = 80, tipo = "Actual" }
      pronostico100 = { umbral = 100, tipo = "Forecasted" }
    }

    content {
      enabled        = true
      threshold      = notification.value.umbral
      threshold_type = notification.value.tipo
      operator       = "GreaterThanOrEqualTo"
      contact_emails = [var.correo_alertas]
      contact_groups = [azurerm_monitor_action_group.principal.id]
    }
  }
}

# Paso 2.7 — Azure SQL Database: fuente relacional del pipeline en la nube (mismo DDL de la Fase 1)

resource "azurerm_mssql_server" "fuente" {
  # Nombre global: sql-dataknow-dev-cus-8u4p
  name                = "sql-${local.base}-${local.sufijo}"
  resource_group_name = azurerm_resource_group.principal.name
  location            = azurerm_resource_group.principal.location
  version             = "12.0"
  minimum_tls_version = "1.2"

  # Misma postura que Storage y Key Vault: acceso por red pública filtrado por firewall,
  # protección principal en la identidad
  public_network_access_enabled = true

  # Solo Entra ID: no existe usuario sa ni contraseñas que guardar o filtrar
  azuread_administrator {
    login_username              = var.sql_admin_entra_login
    object_id                   = data.azurerm_client_config.actual.object_id
    tenant_id                   = data.azurerm_client_config.actual.tenant_id
    azuread_authentication_only = true
  }

  tags = local.etiquetas
}

resource "azurerm_mssql_database" "fuente" {
  name      = "logitrack_source"
  server_id = azurerm_mssql_server.fuente.id

  # Serverless: factura por segundo de uso y se pausa sola; en pausa solo cuesta el almacenamiento
  sku_name                    = var.sql_sku
  min_capacity                = var.sql_min_vcores
  auto_pause_delay_in_minutes = var.sql_autopausa_minutos
  max_size_gb                 = var.sql_tamano_max_gb

  # Respaldos en almacenamiento local (LRS): más baratos que los geo-redundantes por defecto;
  # la base se puede regenerar desde la semilla de la Fase 1
  storage_account_type = "Local"
  zone_redundant       = false

  tags = local.etiquetas
}

resource "azurerm_mssql_firewall_rule" "ips_permitidas" {
  for_each = toset(var.sql_ips_permitidas)

  name             = "ip-${replace(each.value, ".", "-")}"
  server_id        = azurerm_mssql_server.fuente.id
  start_ip_address = each.value
  end_ip_address   = each.value
}

# 0.0.0.0 es el valor especial de Azure para "servicios de Azure" (no abre Internet)
resource "azurerm_mssql_firewall_rule" "servicios_azure" {
  count = var.sql_permitir_servicios_azure ? 1 : 0

  name             = "AllowAllWindowsAzureIps"
  server_id        = azurerm_mssql_server.fuente.id
  start_ip_address = "0.0.0.0"
  end_ip_address   = "0.0.0.0"
}

# Auditoría de SQL hacia Log Analytics (tabla SQLSecurityAuditEvents): quién consultó qué y cuándo.
# Azure exige el diagnóstico sobre la base master antes de activar la política del servidor.
resource "azurerm_monitor_diagnostic_setting" "sql_auditoria" {
  name                       = "diag-a-log-analytics"
  target_resource_id         = "${azurerm_mssql_server.fuente.id}/databases/master"
  log_analytics_workspace_id = azurerm_log_analytics_workspace.principal.id

  enabled_log {
    category = "SQLSecurityAuditEvents"
  }
}

resource "azurerm_mssql_server_extended_auditing_policy" "fuente" {
  server_id              = azurerm_mssql_server.fuente.id
  log_monitoring_enabled = true

  depends_on = [azurerm_monitor_diagnostic_setting.sql_auditoria]
}

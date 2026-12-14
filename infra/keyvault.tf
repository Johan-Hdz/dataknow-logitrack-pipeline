# Paso 2.6 — Key Vault: gestor de secretos con permisos por RBAC y auditoría

resource "azurerm_key_vault" "principal" {
  # Nombre global de máximo 24 caracteres, por ejemplo kvdataknowdevcus8u4p
  name                = "kv${local.base_compacta}${local.sufijo}"
  location            = azurerm_resource_group.principal.location
  resource_group_name = azurerm_resource_group.principal.name
  tenant_id           = data.azurerm_client_config.actual.tenant_id
  sku_name            = "standard"

  # Permisos con roles de Azure (RBAC) en vez de políticas de acceso: se auditan y asignan igual que el resto
  rbac_authorization_enabled = true

  soft_delete_retention_days = var.borrado_suave_dias
  purge_protection_enabled   = var.kv_proteccion_purga

  # Misma postura que el Data Lake: la protección es la identidad, no la red
  public_network_access_enabled = true

  tags = local.etiquetas
}

# Quien despliega administra secretos. Los servicios (Data Factory, Databricks) recibirán
# solo "Key Vault Secrets User" en el paso 2.9: leer, nunca escribir.
resource "azurerm_role_assignment" "kv_desplegador" {
  scope                = azurerm_key_vault.principal.id
  role_definition_name = "Key Vault Administrator"
  principal_id         = data.azurerm_client_config.actual.object_id
  principal_type       = "User"
}

# Auditoría: quién leyó o cambió qué secreto y cuándo (tabla AZKVAuditLogs)
resource "azurerm_monitor_diagnostic_setting" "key_vault" {
  name                           = "diag-a-log-analytics"
  target_resource_id             = azurerm_key_vault.principal.id
  log_analytics_workspace_id     = azurerm_log_analytics_workspace.principal.id
  log_analytics_destination_type = "Dedicated"

  enabled_log {
    category_group = "audit"
  }

  enabled_metric {
    category = "AllMetrics"
  }
}

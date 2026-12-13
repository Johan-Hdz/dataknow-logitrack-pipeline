# Paso 2.5 — Data Lake: ADLS Gen2 con una capa Medallion por contenedor

resource "azurerm_storage_account" "datalake" {
  # Nombre global sin guiones, por ejemplo stdataknowdevcus8u4p
  name                     = "st${local.base_compacta}${local.sufijo}"
  resource_group_name      = azurerm_resource_group.principal.name
  location                 = azurerm_resource_group.principal.location
  account_kind             = "StorageV2"
  account_tier             = "Standard"
  account_replication_type = var.datalake_replicacion

  # Espacio de nombres jerárquico: carpetas reales, renombrado atómico y ACL de POSIX (lo que hace a la cuenta ADLS Gen2)
  is_hns_enabled = true

  # Seguridad por defecto
  min_tls_version                 = "TLS1_2"
  https_traffic_only_enabled      = true
  allow_nested_items_to_be_public = false
  shared_access_key_enabled       = false # solo Entra ID: sin llaves de cuenta ni SAS firmadas con llave
  default_to_oauth_authentication = true  # el portal usa Entra ID al explorar los datos

  # Acceso por red pública: Databricks sin VNet propia, Data Factory y la máquina local la necesitan.
  # La protección está en la identidad (Entra ID + RBAC), no en la red. Ver README de infra.
  # (public_network_access reemplaza a public_network_access_enabled, obsoleto en azurerm 5.x)
  public_network_access = "Enabled"

  # Sin usuarios locales de SFTP/NFS: el único acceso es con identidades de Entra ID
  local_user_enabled = false

  blob_properties {
    delete_retention_policy {
      days = var.borrado_suave_dias
    }
    container_delete_retention_policy {
      days = var.borrado_suave_dias
    }
  }

  tags = local.etiquetas
}

# bronze, silver, gold y operaciones (logs de ingesta, reportes de calidad, tabla de errores y marcas de agua).
# Con storage_account_id el contenedor se crea por Azure Resource Manager, sin usar el plano de datos.
resource "azurerm_storage_container" "capas" {
  for_each = toset(var.datalake_contenedores)

  name                  = each.value
  storage_account_id    = azurerm_storage_account.datalake.id
  container_access_type = "private"
}

# Quien despliega (Ingeniero de Datos) lee y escribe datos. Ser Owner no da acceso a los datos:
# en Azure, el plano de control y el plano de datos tienen roles distintos.
resource "azurerm_role_assignment" "datalake_desplegador" {
  scope                = azurerm_storage_account.datalake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = data.azurerm_client_config.actual.object_id
  principal_type       = "User"
}

# Auditoría de accesos a los datos (quién leyó, escribió o borró qué blob y cuándo): tabla StorageBlobLogs
resource "azurerm_monitor_diagnostic_setting" "datalake_blob" {
  name                       = "diag-a-log-analytics"
  target_resource_id         = "${azurerm_storage_account.datalake.id}/blobServices/default"
  log_analytics_workspace_id = azurerm_log_analytics_workspace.principal.id

  enabled_log {
    category = "StorageRead"
  }
  enabled_log {
    category = "StorageWrite"
  }
  enabled_log {
    category = "StorageDelete"
  }

  enabled_metric {
    category = "Transaction"
  }
}

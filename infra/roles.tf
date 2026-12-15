# Paso 2.9 — Mínimo privilegio: cada componente con su propia identidad y solo los permisos que usa.
# Los roles de datos se asignan por contenedor, no sobre toda la cuenta.

locals {
  # Data Factory extrae de SQL y escribe en bronze; registra la ingesta en operaciones.
  # Databricks lee bronze (nunca lo modifica) y escribe silver, gold y operaciones.
  roles_contenedores = {
    adf_bronze_escritura      = { contenedor = "bronze", rol = "Storage Blob Data Contributor", principal = azurerm_data_factory.principal.identity[0].principal_id }
    adf_operaciones_escritura = { contenedor = "operaciones", rol = "Storage Blob Data Contributor", principal = azurerm_data_factory.principal.identity[0].principal_id }
    dbx_bronze_lectura        = { contenedor = "bronze", rol = "Storage Blob Data Reader", principal = azurerm_databricks_access_connector.datalake.identity[0].principal_id }
    dbx_silver_escritura      = { contenedor = "silver", rol = "Storage Blob Data Contributor", principal = azurerm_databricks_access_connector.datalake.identity[0].principal_id }
    dbx_gold_escritura        = { contenedor = "gold", rol = "Storage Blob Data Contributor", principal = azurerm_databricks_access_connector.datalake.identity[0].principal_id }
    dbx_operaciones_escritura = { contenedor = "operaciones", rol = "Storage Blob Data Contributor", principal = azurerm_databricks_access_connector.datalake.identity[0].principal_id }
  }
}

resource "azurerm_role_assignment" "contenedores" {
  for_each = local.roles_contenedores

  scope                = azurerm_storage_container.capas[each.value.contenedor].id
  role_definition_name = each.value.rol
  principal_id         = each.value.principal
  principal_type       = "ServicePrincipal"
}

# Data Factory solo lee secretos (por ejemplo, el webhook de notificaciones de la Fase 4)
resource "azurerm_role_assignment" "adf_key_vault" {
  scope                = azurerm_key_vault.principal.id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_data_factory.principal.identity[0].principal_id
  principal_type       = "ServicePrincipal"
}

# Data Factory ejecuta notebooks de Databricks con su identidad administrada (sin tokens personales).
# Databricks exige Contributor sobre el workspace para este tipo de autenticación.
resource "azurerm_role_assignment" "adf_databricks" {
  scope                = azurerm_databricks_workspace.principal.id
  role_definition_name = "Contributor"
  principal_id         = azurerm_data_factory.principal.identity[0].principal_id
  principal_type       = "ServicePrincipal"
}

# Paso 3.7 — Unity Catalog entrega a Spark credenciales temporales (SAS de delegación de usuario)
# firmadas con la identidad del Access Connector. Pedir la clave de delegación es una acción de
# la cuenta (blobServices/generateUserDelegationKey), no de un contenedor: con roles solo por
# contenedor falla con "Request for user delegation key is not authorized".
# Storage Blob Delegator solo permite pedir esa clave; no da acceso a ningún dato. El acceso real
# sigue limitado por los roles de cada contenedor (patrón documentado por Azure Databricks).
resource "azurerm_role_assignment" "dbx_delegador" {
  scope                = azurerm_storage_account.datalake.id
  role_definition_name = "Storage Blob Delegator"
  principal_id         = azurerm_databricks_access_connector.datalake.identity[0].principal_id
  principal_type       = "ServicePrincipal"
}

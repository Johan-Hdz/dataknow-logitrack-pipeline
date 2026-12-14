# Los scripts del pipeline consumen estos valores con: terraform output -json

output "entorno" {
  description = "Entorno desplegado."
  value       = var.entorno
}

output "region" {
  description = "Región de todos los recursos."
  value       = var.region
}

output "prefijo_nombres" {
  description = "Parte común de los nombres de recursos."
  value       = local.base
}

output "grupo_recursos" {
  description = "Grupo de recursos del entorno."
  value       = azurerm_resource_group.principal.name
}

output "log_analytics_workspace_id" {
  description = "Id del workspace de Log Analytics (destino de los diagnósticos)."
  value       = azurerm_log_analytics_workspace.principal.id
}

output "action_group_id" {
  description = "Id del Action Group que reciben las reglas de alerta."
  value       = azurerm_monitor_action_group.principal.id
}

output "datalake_nombre" {
  description = "Cuenta ADLS Gen2 del Data Lake."
  value       = azurerm_storage_account.datalake.name
}

output "datalake_dfs_endpoint" {
  description = "Endpoint DFS para rutas abfss://<contenedor>@<cuenta>.dfs.core.windows.net/."
  value       = azurerm_storage_account.datalake.primary_dfs_endpoint
}

output "datalake_contenedores" {
  description = "Contenedores creados (capas Medallion y operación)."
  value       = [for c in azurerm_storage_container.capas : c.name]
}

output "key_vault_nombre" {
  description = "Nombre del Key Vault."
  value       = azurerm_key_vault.principal.name
}

output "key_vault_uri" {
  description = "URI del Key Vault para leer secretos desde el pipeline."
  value       = azurerm_key_vault.principal.vault_uri
}

output "sql_servidor_fqdn" {
  description = "Servidor de Azure SQL para la carga y para el linked service de Data Factory."
  value       = azurerm_mssql_server.fuente.fully_qualified_domain_name
}

output "sql_base_datos" {
  description = "Base fuente del pipeline."
  value       = azurerm_mssql_database.fuente.name
}

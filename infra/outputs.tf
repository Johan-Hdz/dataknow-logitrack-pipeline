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

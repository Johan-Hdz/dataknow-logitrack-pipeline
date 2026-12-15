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

output "data_factory_nombre" {
  description = "Data Factory que orquesta el pipeline."
  value       = azurerm_data_factory.principal.name
}

output "databricks_url" {
  description = "URL del workspace de Databricks."
  value       = "https://${azurerm_databricks_workspace.principal.workspace_url}"
}

output "databricks_access_connector_id" {
  description = "Id del Access Connector para la credencial de almacenamiento de Unity Catalog."
  value       = azurerm_databricks_access_connector.datalake.id
}

# Azure SQL no se administra con azurerm a nivel de usuarios: este T-SQL se ejecuta una vez en el
# Editor de consultas. WITH OBJECT_ID evita que el servidor tenga que consultar Microsoft Graph.
output "sql_permisos_data_factory" {
  description = "T-SQL que da a Data Factory solo lectura sobre logitrack_source."
  value       = <<-SQL
    IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = N'${azurerm_data_factory.principal.name}')
        CREATE USER [${azurerm_data_factory.principal.name}] FROM EXTERNAL PROVIDER WITH OBJECT_ID = '${azurerm_data_factory.principal.identity[0].principal_id}';
    ALTER ROLE db_datareader ADD MEMBER [${azurerm_data_factory.principal.name}];
  SQL
}

output "log_analytics_customer_id" {
  description = "Id del workspace de Log Analytics para consultas KQL desde scripts y alertas."
  value       = azurerm_log_analytics_workspace.principal.workspace_id
}

output "data_factory_principal_id" {
  description = "Object id de la identidad administrada de Data Factory."
  value       = azurerm_data_factory.principal.identity[0].principal_id
}

output "databricks_workspace_id" {
  description = "Id numérico del workspace de Databricks (parte de la URL y de la API)."
  value       = azurerm_databricks_workspace.principal.workspace_id
}

output "databricks_access_connector_principal_id" {
  description = "Object id de la identidad del Access Connector."
  value       = azurerm_databricks_access_connector.datalake.identity[0].principal_id
}

output "databricks_tipo_nodo" {
  description = "Tamaño de VM para los clústeres de nodo único (validado en el paso 2.10); lo usan el script de validación y los clústeres de trabajo."
  value       = var.databricks_tipo_nodo
}

# Inventario completo: nombre e id de Azure de cada recurso principal
output "recursos" {
  description = "Nombre e id de Azure de cada recurso creado, para scripts y para docs/recursos_azure.md."
  value = {
    grupo_recursos       = { nombre = azurerm_resource_group.principal.name, id = azurerm_resource_group.principal.id }
    log_analytics        = { nombre = azurerm_log_analytics_workspace.principal.name, id = azurerm_log_analytics_workspace.principal.id }
    action_group         = { nombre = azurerm_monitor_action_group.principal.name, id = azurerm_monitor_action_group.principal.id }
    presupuesto          = { nombre = try(azurerm_consumption_budget_subscription.mensual[0].name, null), id = try(azurerm_consumption_budget_subscription.mensual[0].id, null) }
    datalake             = { nombre = azurerm_storage_account.datalake.name, id = azurerm_storage_account.datalake.id }
    key_vault            = { nombre = azurerm_key_vault.principal.name, id = azurerm_key_vault.principal.id }
    sql_servidor         = { nombre = azurerm_mssql_server.fuente.name, id = azurerm_mssql_server.fuente.id }
    sql_base_datos       = { nombre = azurerm_mssql_database.fuente.name, id = azurerm_mssql_database.fuente.id }
    data_factory         = { nombre = azurerm_data_factory.principal.name, id = azurerm_data_factory.principal.id }
    databricks_workspace = { nombre = azurerm_databricks_workspace.principal.name, id = azurerm_databricks_workspace.principal.id }
    access_connector     = { nombre = azurerm_databricks_access_connector.datalake.name, id = azurerm_databricks_access_connector.datalake.id }
  }
}

output "data_factory_linked_services" {
  description = "Linked services de Data Factory (paso 3.3): fuente SQL y Data Lake."
  value = {
    sql_fuente = azapi_resource.sql_fuente.name
    datalake   = azurerm_data_factory_linked_service_data_lake_storage_gen2.datalake.name
  }
}

output "data_factory_datasets" {
  description = "Datasets parametrizados de Data Factory (paso 3.3)."
  value = {
    sql_consulta     = azurerm_data_factory_dataset_azure_sql_table.sql_consulta.name
    bronze_parquet   = azurerm_data_factory_dataset_parquet.bronze.name
    operaciones_json = azurerm_data_factory_custom_dataset.operaciones_json.name
  }
}

output "data_factory_pipelines" {
  description = "Pipelines de Data Factory (pasos 3.4 y 4.4)."
  value = {
    bronze  = azapi_resource.pipeline_bronze.name
    tareas  = [for p in azapi_resource.pipelines_tarea : p.name]
    maestro = try(azapi_resource.pipeline_maestro[0].name, null)
  }
}

output "databricks_jobs" {
  description = "Id de los jobs de Databricks que ejecuta Data Factory (paso 4.3)."
  value       = { for nombre, job in databricks_job.pipeline : nombre => job.id }
}

output "data_factory_client_id" {
  description = "Client id de la identidad administrada de Data Factory: con él aparece en Databricks (columna Run as de los jobs)."
  value       = data.azapi_resource.identidad_data_factory.output.properties.clientId
}

output "tablero_monitoreo" {
  description = "Libro de Azure Monitor con el historial de ejecuciones (Portal → Monitor → Libros)."
  value       = azurerm_application_insights_workbook.pipeline.display_name
}

output "unity_catalog" {
  description = "Objetos de Unity Catalog (paso 3.7): catálogo, esquemas, ubicaciones externas y clúster de desarrollo."
  value = var.unity_catalog_habilitado ? {
    catalogo             = databricks_catalog.logitrack[0].name
    esquemas             = [for e in databricks_schema.capas : "${e.catalog_name}.${e.name}"]
    ubicaciones_externas = { for k, v in databricks_external_location.contenedores : k => v.name }
    credencial           = databricks_storage_credential.datalake[0].name
    cluster_desarrollo   = databricks_cluster.desarrollo[0].cluster_id
  } : null
}

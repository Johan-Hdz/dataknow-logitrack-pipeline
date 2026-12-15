# Paso 3.3 — Conexiones (linked services) y datasets de Data Factory para la ingesta Bronze.
# Todo con la identidad administrada de Data Factory: no hay cadenas de conexión con contraseña,
# llaves de Storage ni secretos que guardar.

# ---------------------------------------------------------------------------------------------
# Linked services
# ---------------------------------------------------------------------------------------------

# Fuente: Azure SQL con la versión recomendada del conector (server + database + authenticationType).
# azurerm no la soporta: su recurso tipado solo genera la versión heredada (connectionString) y su
# linked service personalizado descarta estas propiedades (Azure responde "typeProperties is null").
# azapi envía el cuerpo tal cual a la API de Azure Resource Manager.
resource "azapi_resource" "sql_fuente" {
  type      = "Microsoft.DataFactory/factories/linkedservices@2018-06-01"
  name      = "ls_sql_logitrack"
  parent_id = azurerm_data_factory.principal.id

  # El esquema embebido de la API 2018-06-01 no conoce las propiedades de la versión recomendada
  schema_validation_enabled = false

  body = {
    properties = {
      type        = "AzureSqlDatabase"
      description = "Fuente del pipeline (logitrack_source) con la identidad administrada de Data Factory; solo lectura (db_datareader)."
      annotations = ["fase3", "bronze"]
      typeProperties = {
        server                 = azurerm_mssql_server.fuente.fully_qualified_domain_name
        database               = azurerm_mssql_database.fuente.name
        encrypt                = "mandatory"
        trustServerCertificate = false
        authenticationType     = "SystemAssignedManagedIdentity"
      }
    }
  }
}

# Data Lake: los permisos son por contenedor (bronze y operaciones, infra/roles.tf), no por cuenta
resource "azurerm_data_factory_linked_service_data_lake_storage_gen2" "datalake" {
  name                 = "ls_datalake"
  data_factory_id      = azurerm_data_factory.principal.id
  url                  = azurerm_storage_account.datalake.primary_dfs_endpoint
  use_managed_identity = true
  description          = "ADLS Gen2 con la identidad administrada de Data Factory; escribe solo en bronze y operaciones."

  annotations = ["fase3", "bronze"]
}

# ---------------------------------------------------------------------------------------------
# Datasets (parametrizados: un dataset sirve para las 7 tablas)
# ---------------------------------------------------------------------------------------------

# Consultas a la fuente. Sin tabla fija: Lookup y Copy envían su propia consulta (ventana incremental).
resource "azurerm_data_factory_dataset_azure_sql_table" "sql_consulta" {
  name              = "ds_sql_consulta"
  data_factory_id   = azurerm_data_factory.principal.id
  linked_service_id = azapi_resource.sql_fuente.id
  folder            = "fuente"
  description       = "Consultas de solo lectura a logitrack_source; la consulta la define cada actividad."
}

# Archivos Parquet de Bronze: bronze/<carpeta>/<archivo>
# La carpeta lleva la tabla y la partición por fecha de ingesta (anio=/mes=/dia=), que arma el pipeline.
resource "azurerm_data_factory_dataset_parquet" "bronze" {
  name                = "ds_bronze_parquet"
  data_factory_id     = azurerm_data_factory.principal.id
  linked_service_name = azurerm_data_factory_linked_service_data_lake_storage_gen2.datalake.name
  folder              = "bronze"
  description         = "Parquet de Bronze con compresión snappy; carpeta y archivo los define el pipeline."
  compression_codec   = "snappy"

  parameters = {
    carpeta = ""
    archivo = ""
  }

  azure_blob_fs_location {
    file_system              = "bronze"
    path                     = "@dataset().carpeta"
    dynamic_path_enabled     = true
    filename                 = "@dataset().archivo"
    dynamic_filename_enabled = true
  }
}

# JSON en el contenedor operaciones: marcas de agua, logs de ingesta y errores del pipeline.
# El recurso tipado de JSON no admite ubicaciones ADLS Gen2 (AzureBlobFSLocation); se usa uno personalizado.
resource "azurerm_data_factory_custom_dataset" "operaciones_json" {
  name            = "ds_operaciones_json"
  data_factory_id = azurerm_data_factory.principal.id
  type            = "Json"
  folder          = "operaciones"
  description     = "Archivos JSON de operación: marcas de agua, logs de ingesta y errores."

  linked_service {
    name = azurerm_data_factory_linked_service_data_lake_storage_gen2.datalake.name
  }

  parameters = {
    carpeta = ""
    archivo = ""
  }

  type_properties_json = jsonencode({
    location = {
      type       = "AzureBlobFSLocation"
      fileSystem = "operaciones"
      folderPath = { value = "@dataset().carpeta", type = "Expression" }
      fileName   = { value = "@dataset().archivo", type = "Expression" }
    }
    encodingName = "UTF-8"
  })
}

# ---------------------------------------------------------------------------------------------
# Paso 3.4 — Semillas de operación y pipeline Bronze
# ---------------------------------------------------------------------------------------------

# Archivos estáticos que el pipeline solo lee (nunca los modifica, así que no hay deriva con Terraform):
# - fila_base.json: fila de una columna a la que las actividades agregan columnas para escribir
#   marcas de agua, logs y errores sin consultar Azure SQL.
# - marca_inicial.json: marca de agua de la primera ejecución de cada tabla (carga completa).
locals {
  semillas_operaciones = {
    "config/fila_base.json"     = jsonencode({ origen = "pl_bronze_ingesta" })
    "config/marca_inicial.json" = jsonencode({ marca_agua = "1900-01-01T00:00:00" })
  }
}

resource "azurerm_storage_blob" "semillas_operaciones" {
  for_each = local.semillas_operaciones

  name                 = each.key
  storage_container_id = azurerm_storage_container.capas["operaciones"].id
  type                 = "Block"
  content_type         = "application/json"
  source_content       = each.value

  # El plano de datos se escribe con Entra ID: hace falta el rol de datos de quien despliega
  depends_on = [azurerm_role_assignment.datalake_desplegador]
}

# Pipeline Bronze. El JSON es la definición nativa de Data Factory, generada por
# pipelines/bronze/generar_pipeline.py; azapi la envía tal cual (azurerm no soporta parámetros
# de tipo arreglo ni todas las propiedades de las actividades).
locals {
  pipeline_bronze = jsondecode(file("${path.module}/../pipelines/bronze/pl_bronze_ingesta.json"))
}

resource "azapi_resource" "pipeline_bronze" {
  type      = "Microsoft.DataFactory/factories/pipelines@2018-06-01"
  name      = local.pipeline_bronze.name
  parent_id = azurerm_data_factory.principal.id

  schema_validation_enabled = false

  body = {
    properties = local.pipeline_bronze.properties
  }

  depends_on = [
    azapi_resource.sql_fuente,
    azurerm_data_factory_dataset_azure_sql_table.sql_consulta,
    azurerm_data_factory_dataset_parquet.bronze,
    azurerm_data_factory_custom_dataset.operaciones_json,
    azurerm_storage_blob.semillas_operaciones,
  ]
}

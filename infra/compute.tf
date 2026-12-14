# Paso 2.9 — Orquestación (Data Factory) y procesamiento (Databricks) con identidades administradas

resource "azurerm_data_factory" "principal" {
  # Nombre global: adf-dataknow-dev-cus-8u4p
  name                   = "adf-${local.base}-${local.sufijo}"
  location               = azurerm_resource_group.principal.location
  resource_group_name    = azurerm_resource_group.principal.name
  public_network_enabled = true

  # Identidad administrada: Data Factory se autentica ante SQL, Storage, Key Vault y Databricks
  # sin contraseñas ni llaves
  identity {
    type = "SystemAssigned"
  }

  tags = local.etiquetas
}

resource "azurerm_databricks_workspace" "principal" {
  name                = "dbw-${local.base}"
  location            = azurerm_resource_group.principal.location
  resource_group_name = azurerm_resource_group.principal.name
  sku                 = var.databricks_sku

  # Azure crea aquí la red, el almacenamiento interno y las VMs de los clústeres
  managed_resource_group_name = "rg-${local.base}-databricks"

  public_network_access_enabled = true

  custom_parameters {
    no_public_ip = var.databricks_no_public_ip
  }

  tags = local.etiquetas
}

# Identidad con la que Unity Catalog lee y escribe el Data Lake (credencial de almacenamiento)
resource "azurerm_databricks_access_connector" "datalake" {
  name                = "dbac-${local.base}"
  location            = azurerm_resource_group.principal.location
  resource_group_name = azurerm_resource_group.principal.name

  identity {
    type = "SystemAssigned"
  }

  tags = local.etiquetas
}

# La suscripción se lee de la variable de entorno ARM_SUBSCRIPTION_ID, que define infra/tf.ps1
# con la sesión de Azure CLI. Así el id de la suscripción no se escribe en ningún archivo.
provider "azurerm" {
  # Los proveedores de recursos se registran con infra/bootstrap/00_verificar_suscripcion.ps1.
  # "none" ya es el valor por defecto en azurerm 5.0; se declara para que quede explícito.
  resource_provider_registrations = "none"

  # Las cuentas de almacenamiento no aceptan llaves compartidas: el plano de datos usa Entra ID
  storage_use_azuread = true

  features {
    key_vault {
      # Un secreto o un Key Vault borrado queda recuperable durante el borrado suave
      purge_soft_delete_on_destroy    = false
      recover_soft_deleted_key_vaults = true
    }

    resource_group {
      # No borra un grupo que todavía contiene recursos creados fuera de Terraform
      prevent_deletion_if_contains_resources = true
    }
  }
}

# Usa la misma sesión de Azure CLI y la misma suscripción (ARM_SUBSCRIPTION_ID) que azurerm
provider "azapi" {}

# Workspace de Databricks con la sesión de Azure CLI (sin tokens personales). El host sale del
# propio recurso: si el workspace aún no existe (plan de prod), el proveedor espera a que exista.
provider "databricks" {
  host                        = "https://${azurerm_databricks_workspace.principal.workspace_url}"
  azure_workspace_resource_id = azurerm_databricks_workspace.principal.id
  auth_type                   = "azure-cli"
}

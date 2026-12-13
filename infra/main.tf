# Sufijo para los nombres que deben ser únicos en todo Azure.
# Se guarda en el estado, así que no cambia entre ejecuciones del mismo entorno.
resource "random_string" "sufijo" {
  length  = 4
  upper   = false
  special = false
}

# Identidad con la que se ejecuta Terraform (tu usuario): tenant y object id para roles y accesos
data "azurerm_client_config" "actual" {}

# Generado por infra/bootstrap/01_crear_backend.ps1. Sin secretos: autenticación con Entra ID.
resource_group_name  = "rg-dataknow-bootstrap"
storage_account_name = "sttfdataknow3911"
container_name       = "tfstate"
key                  = "dataknow-logitrack/prod.tfstate"
use_azuread_auth     = true

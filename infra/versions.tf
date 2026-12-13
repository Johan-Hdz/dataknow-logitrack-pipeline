terraform {
  required_version = ">= 1.17.0, < 2.0.0"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 5.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.7"
    }
  }

  # Backend parcial: los valores vienen de envs/<entorno>.backend.hcl,
  # que genera infra/bootstrap/01_crear_backend.ps1. Cada entorno tiene su propia clave de estado.
  backend "azurerm" {}
}

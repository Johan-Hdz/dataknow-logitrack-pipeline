locals {
  # Abreviatura de la región para los nombres de recursos
  abreviaturas_region = {
    centralus      = "cus"
    southcentralus = "scus"
    westus3        = "wus3"
    westus         = "wus"
    canadacentral  = "cac"
  }
  region_corta = local.abreviaturas_region[var.region]

  # Convención <tipo>-<proyecto>-<entorno>-<región>, por ejemplo rg-dataknow-dev-cus
  base = "${var.proyecto}-${var.entorno}-${local.region_corta}"

  # Storage y Key Vault exigen nombres únicos en todo Azure: base sin guiones más un sufijo aleatorio
  base_compacta = replace(local.base, "-", "")
  sufijo        = random_string.sufijo.result

  etiquetas = merge(
    {
      proyecto       = "dataknow-logitrack"
      entorno        = var.entorno
      gestionado-por = "terraform"
      repositorio    = "github.com/Johan-Hdz/dataknow-logitrack-pipeline"
    },
    var.etiquetas_adicionales
  )
}

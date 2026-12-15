# Paso 3.8 — Recursos de la capa Silver: catálogos de referencia, clave HMAC y notebook.

# Catálogos de referencia (seeds de la Fase 1, S-06) en operaciones/seeds/: Silver los usa para
# traducir motivos de fallo, vehículos, segmentos, ciudades y tipos de novedad.
# content_md5 hace que un cambio en el CSV del repositorio se vuelva a subir.
resource "azurerm_storage_blob" "seeds" {
  for_each = fileset("${path.module}/../data-generation/seeds", "*.csv")

  name                 = "seeds/${each.value}"
  storage_container_id = azurerm_storage_container.capas["operaciones"].id
  type                 = "Block"
  content_type         = "text/csv"
  source               = "${path.module}/../data-generation/seeds/${each.value}"
  content_md5          = filemd5("${path.module}/../data-generation/seeds/${each.value}")

  depends_on = [azurerm_role_assignment.datalake_desplegador]
}

# Clave del HMAC-SHA256 con el que Silver seudonimiza la PII. Un hash sin clave de un documento
# o un nombre se revierte por fuerza bruta; con clave, no sin ella.
resource "random_password" "hmac_pii" {
  length  = 64
  special = false
}

# Fuente de verdad de la clave: Key Vault (auditado en Log Analytics)
resource "azurerm_key_vault_secret" "hmac_pii" {
  name         = "hmac-pii"
  value        = random_password.hmac_pii.result
  key_vault_id = azurerm_key_vault.principal.id
  content_type = "Clave HMAC-SHA256 para seudonimizar PII en Silver"

  depends_on = [azurerm_role_assignment.kv_desplegador]
}

# Ámbito de secretos de Databricks con la misma clave. Un ámbito respaldado por Key Vault
# exige dar permisos a la aplicación AzureDatabricks en Entra ID; este ámbito lo administra
# Databricks y Terraform copia el valor desde la misma fuente.
resource "databricks_secret_scope" "pipeline" {
  count = local.uc_activo

  name = "dataknow-${var.entorno}"
}

resource "databricks_secret" "hmac_pii" {
  count = local.uc_activo

  scope        = databricks_secret_scope.pipeline[0].name
  key          = "hmac-pii"
  string_value = azurerm_key_vault_secret.hmac_pii.value
}

resource "databricks_notebook" "silver" {
  count = local.uc_activo

  path   = "/Shared/dataknow/silver/silver_transformar"
  source = "${path.module}/../pipelines/silver/silver_transformar.py"
}

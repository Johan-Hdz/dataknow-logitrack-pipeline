# Pasos 3.10 a 3.12 — Notebooks de Gold y de pruebas de calidad (se despliegan desde el repositorio)

resource "databricks_notebook" "gold" {
  count = local.uc_activo

  path   = "/Shared/dataknow/gold/gold_transformar"
  source = "${path.module}/../pipelines/gold/gold_transformar.py"
}

resource "databricks_notebook" "pruebas_calidad" {
  count = local.uc_activo

  path   = "/Shared/dataknow/calidad/pruebas_calidad"
  source = "${path.module}/../pipelines/calidad/pruebas_calidad.py"
}

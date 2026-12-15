# Variables comunes. Cada paso de la Fase 2 agrega las de sus recursos.
# Los valores por entorno van en envs/<entorno>.tfvars (ignorado por Git);
# las plantillas versionadas son envs/<entorno>.tfvars.example.

variable "entorno" {
  description = "Entorno a desplegar. Cada uno tiene su archivo de variables y su propio estado."
  type        = string

  validation {
    condition     = contains(["dev", "prod"], var.entorno)
    error_message = "El entorno debe ser dev o prod."
  }
}

variable "region" {
  description = "Región de Azure. La política de la suscripción Azure for Students solo permite estas cinco."
  type        = string
  default     = "centralus"

  validation {
    condition     = contains(["centralus", "southcentralus", "westus3", "westus", "canadacentral"], var.region)
    error_message = "Región no permitida por la política de la suscripción."
  }
}

variable "proyecto" {
  description = "Nombre corto del proyecto; forma parte del nombre de todos los recursos."
  type        = string
  default     = "dataknow"

  validation {
    condition     = can(regex("^[a-z0-9]{3,10}$", var.proyecto))
    error_message = "Entre 3 y 10 letras minúsculas o números, sin guiones (se usa en nombres de Storage)."
  }
}

variable "etiquetas_adicionales" {
  description = "Etiquetas que se suman a las comunes en todos los recursos."
  type        = map(string)
  default     = {}
}

# --- Paso 2.4: base y monitoreo ---

variable "correo_alertas" {
  description = "Correo que reciben el Action Group (fallos del pipeline) y las alertas del presupuesto."
  type        = string

  validation {
    condition     = can(regex("^[^@\\s]+@[^@\\s]+\\.[a-z]{2,}$", var.correo_alertas))
    error_message = "Debe ser un correo válido."
  }
}

variable "log_retencion_dias" {
  description = "Días que Log Analytics conserva los registros. 30 es el mínimo y no tiene costo de retención."
  type        = number
  default     = 30

  validation {
    condition     = var.log_retencion_dias >= 30 && var.log_retencion_dias <= 730
    error_message = "Entre 30 y 730 días."
  }
}

variable "log_cuota_diaria_gb" {
  description = "Límite diario de ingesta de Log Analytics en GB; -1 sin límite. Protege el crédito si un recurso genera registros de más."
  type        = number
  default     = 0.5
}

variable "gestionar_presupuesto_suscripcion" {
  description = "Si este entorno crea el presupuesto de la suscripción. Solo un estado debe administrarlo (dev), porque el presupuesto es de toda la suscripción."
  type        = bool
  default     = false
}

variable "presupuesto_mensual_usd" {
  description = "Monto mensual del presupuesto de la suscripción en USD (la guía recomienda 10)."
  type        = number
  default     = 10
}

variable "presupuesto_fecha_inicio" {
  description = "Inicio del presupuesto: primer día de un mes, en formato AAAA-MM-01T00:00:00Z."
  type        = string
  default     = "2026-12-01T00:00:00Z"

  validation {
    condition     = can(regex("^\\d{4}-\\d{2}-01T00:00:00Z$", var.presupuesto_fecha_inicio))
    error_message = "Debe ser el primer día de un mes: AAAA-MM-01T00:00:00Z."
  }
}

# --- Paso 2.5: Data Lake ---

variable "datalake_replicacion" {
  description = "Replicación de la cuenta del Data Lake: LRS en dev (más barata), ZRS o GRS en producción real."
  type        = string
  default     = "LRS"

  validation {
    condition     = contains(["LRS", "ZRS", "GRS", "RAGRS"], var.datalake_replicacion)
    error_message = "Valores válidos: LRS, ZRS, GRS o RAGRS."
  }
}

variable "datalake_contenedores" {
  description = "Contenedores del Data Lake: una capa Medallion por contenedor más uno para la operación del pipeline."
  type        = list(string)
  default     = ["bronze", "silver", "gold", "operaciones"]
}

variable "borrado_suave_dias" {
  description = "Días que se conservan blobs, contenedores y secretos borrados antes de eliminarlos definitivamente."
  type        = number
  default     = 7

  validation {
    condition     = var.borrado_suave_dias >= 7 && var.borrado_suave_dias <= 90
    error_message = "Entre 7 y 90 días (mínimo y máximo de Key Vault)."
  }
}

# --- Paso 2.6: Key Vault ---

variable "kv_proteccion_purga" {
  description = "Protección contra purga del Key Vault. Irreversible: en prod va activa; en dev se deja apagada para poder recrear el entorno."
  type        = bool
  default     = false
}

# --- Paso 2.7: Azure SQL (fuente del pipeline) ---

variable "sql_admin_entra_login" {
  description = "Usuario de Entra ID administrador del servidor SQL (tu UPN). El servidor no acepta usuarios con contraseña."
  type        = string
}

variable "sql_ips_permitidas" {
  description = "IPs públicas que pueden conectarse al servidor SQL (tu máquina, para la carga inicial)."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for ip in var.sql_ips_permitidas : can(cidrhost("${ip}/32", 0))])
    error_message = "Cada valor debe ser una IPv4 pública, por ejemplo 201.141.10.20."
  }
}

variable "sql_permitir_servicios_azure" {
  description = "Regla 0.0.0.0 que deja entrar a servicios de Azure (Data Factory con Azure IR). Sin VNet no hay alternativa gratuita."
  type        = bool
  default     = true
}

variable "sql_sku" {
  description = "SKU de la base. GP_S_Gen5_2 = General Purpose serverless, hasta 2 vCores, se pausa sola."
  type        = string
  default     = "GP_S_Gen5_2"
}

variable "sql_min_vcores" {
  description = "vCores mínimos mientras la base está activa (serverless)."
  type        = number
  default     = 0.5
}

variable "sql_autopausa_minutos" {
  description = "Minutos sin actividad antes de pausar la base; en pausa solo se paga almacenamiento. Mínimo 60."
  type        = number
  default     = 60
}

variable "sql_tamano_max_gb" {
  description = "Tamaño máximo de la base. Los datos de la Fase 1 ocupan menos de 1 GB."
  type        = number
  default     = 5
}

# --- Paso 2.9: Data Factory y Databricks ---

variable "databricks_sku" {
  description = "SKU del workspace. premium habilita control de acceso por roles, Unity Catalog y registros de auditoría."
  type        = string
  default     = "premium"

  validation {
    condition     = contains(["standard", "premium", "trial"], var.databricks_sku)
    error_message = "Valores válidos: standard, premium o trial."
  }
}

variable "databricks_no_public_ip" {
  description = "Conectividad segura (sin IP pública en los nodos). Con la red administrada crea un NAT Gateway con costo por hora: false en dev, true en prod."
  type        = bool
  default     = false
}

variable "databricks_tipo_nodo" {
  description = "Tamaño de VM del clúster de nodo único; debe tener cuota y estar en la lista de Databricks (se valida en el paso 2.10)."
  type        = string
  default     = "Standard_D4ds_v4"
}

# --- Fase 3: Unity Catalog ---

variable "unity_catalog_habilitado" {
  description = "Crea en el workspace la credencial, las ubicaciones externas, el catálogo, los esquemas, el clúster de desarrollo y los notebooks. false en un entorno cuyo workspace aún no existe (plan de prod)."
  type        = bool
  default     = true
}

# --- Fase 4: orquestación y alertas ---

variable "disparador_activo" {
  description = "Si el disparador diario de las 02:00 (America/Bogota) queda iniciado. false lo detiene sin borrarlo."
  type        = bool
  default     = true
}

variable "alertas_frecuencia" {
  description = "Cada cuánto evalúa Azure Monitor las reglas de correo (duración ISO 8601). Más frecuente = aviso más rápido y mayor costo."
  type        = string
  default     = "PT5M"

  validation {
    condition     = contains(["PT5M", "PT10M", "PT15M", "PT30M"], var.alertas_frecuencia)
    error_message = "Valores válidos: PT5M, PT10M, PT15M o PT30M."
  }
}

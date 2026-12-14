<#
.SYNOPSIS
    Crea el backend remoto de Terraform (paso 2.2 de la Fase 2).

.DESCRIPTION
    Terraform no puede guardar su estado en una cuenta que él mismo todavía no crea,
    por eso el backend se crea con Azure CLI, una sola vez:
      1. Grupo de recursos rg-dataknow-bootstrap.
      2. Cuenta de almacenamiento sin llaves compartidas (solo Entra ID), TLS 1.2,
         sin acceso público a blobs y solo HTTPS.
      3. Versionado de blobs y borrado suave de 7 días: se puede recuperar un estado dañado.
      4. Rol Storage Blob Data Contributor para el usuario que ejecuta el script.
      5. Contenedor tfstate y bloqueo CanNotDelete sobre la cuenta.
      6. infra/envs/<entorno>.backend.hcl para dev y prod, con una clave de estado por entorno.
    Es idempotente: si se ejecuta de nuevo, solo crea lo que falte.

.EXAMPLE
    .\infra\bootstrap\01_crear_backend.ps1
    .\infra\bootstrap\01_crear_backend.ps1 -Sufijo a1b2
#>
param(
    [string]$Region = "centralus",
    [string]$GrupoRecursos = "rg-dataknow-bootstrap",
    [string]$Contenedor = "tfstate",
    # 4 caracteres para que el nombre de la cuenta sea único en Azure.
    # Por defecto: los 4 primeros del id de la suscripción (mismo nombre en cada ejecución).
    [ValidatePattern('^[a-z0-9]{4}$')]
    [string]$Sufijo
)
$ErrorActionPreference = "Stop"

# Ejecuta az y detiene el script si falla (PowerShell no lo hace solo con programas externos).
# En Windows az es az.cmd: no usar ( ) | < > en --query porque cmd.exe los interpreta.
function Invoke-Az {
    $resultado = & az @args
    if ($LASTEXITCODE -ne 0) { throw "Falló: az $($args -join ' ')" }
    return $resultado
}

# Ejecuta az sin detener el script; devuelve $null si falla (para comprobar si algo existe)
function Test-Az {
    $anterior = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    $resultado = & az @args 2>$null
    $codigo = $LASTEXITCODE
    $ErrorActionPreference = $anterior
    if ($codigo -eq 0) { return $resultado } else { return $null }
}

$raiz = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$evidencia = Join-Path $raiz "docs\evidencias\fase2\02_backend_remoto.txt"
$etiquetas = @("proyecto=dataknow-logitrack", "componente=terraform-state", "gestionado-por=script-bootstrap")

$suscripcion = Invoke-Az account show --query id -o tsv
if (-not $Sufijo) { $Sufijo = $suscripcion.Substring(0, 4).ToLower() }
$cuenta = "sttfdataknow$Sufijo"

Write-Host "1/6 Grupo de recursos $GrupoRecursos en $Region"
Invoke-Az group create --name $GrupoRecursos --location $Region --tags @etiquetas --output none

Write-Host "2/6 Cuenta de almacenamiento $cuenta"
if (-not (Test-Az storage account show --name $cuenta --resource-group $GrupoRecursos --query id -o tsv)) {
    $disponible = Invoke-Az storage account check-name --name $cuenta --query nameAvailable -o tsv
    if ($disponible -ne "true") {
        throw "El nombre $cuenta ya existe en Azure. Ejecuta de nuevo con -Sufijo y 4 letras minúsculas o números."
    }
    Invoke-Az storage account create --name $cuenta --resource-group $GrupoRecursos --location $Region `
        --sku Standard_LRS --kind StorageV2 --min-tls-version TLS1_2 --https-only true `
        --allow-blob-public-access false --allow-shared-key-access false `
        --tags @etiquetas --output none
}

Write-Host "3/6 Versionado y borrado suave de 7 días"
Invoke-Az storage account blob-service-properties update --account-name $cuenta --resource-group $GrupoRecursos `
    --enable-versioning true --enable-delete-retention true --delete-retention-days 7 `
    --enable-container-delete-retention true --container-delete-retention-days 7 --output none

Write-Host "4/6 Rol Storage Blob Data Contributor para tu usuario"
$idCuenta = Invoke-Az storage account show --name $cuenta --resource-group $GrupoRecursos --query id -o tsv
$idUsuario = Invoke-Az ad signed-in-user show --query id -o tsv
$rol = "Storage Blob Data Contributor"
# Se cuenta en PowerShell: en Windows, az es az.cmd y cmd.exe rompe los argumentos con ( ) | < >
$asignaciones = @(Invoke-Az role assignment list --assignee $idUsuario --role $rol --scope $idCuenta --query "[].id" -o tsv)
if ($asignaciones.Count -eq 0) {
    Invoke-Az role assignment create --assignee-object-id $idUsuario --assignee-principal-type User `
        --role $rol --scope $idCuenta --output none
}

Write-Host "5/6 Contenedor $Contenedor (el rol puede tardar unos minutos en propagarse)"
$creado = $false
for ($i = 1; $i -le 12 -and -not $creado; $i++) {
    Test-Az storage container create --name $Contenedor --account-name $cuenta --auth-mode login --output none | Out-Null
    if ($LASTEXITCODE -eq 0) { $creado = $true } else {
        Write-Host "   Esperando la propagación del rol ($i/12)..."
        Start-Sleep -Seconds 15
    }
}
if (-not $creado) { throw "No se pudo crear el contenedor. Espera unos minutos y ejecuta el script de nuevo." }
Invoke-Az lock create --name no-borrar-estado --lock-type CanNotDelete --resource-group $GrupoRecursos `
    --resource-name $cuenta --resource-type Microsoft.Storage/storageAccounts `
    --notes "Contiene el estado de Terraform de dev y prod" --output none

Write-Host "6/6 Archivos de configuración del backend"
$utf8SinBom = New-Object System.Text.UTF8Encoding($false)
foreach ($entorno in @("dev", "prod")) {
    $contenido = @(
        "# Generado por infra/bootstrap/01_crear_backend.ps1. Sin secretos: autenticación con Entra ID.",
        "resource_group_name  = `"$GrupoRecursos`"",
        "storage_account_name = `"$cuenta`"",
        "container_name       = `"$Contenedor`"",
        "key                  = `"dataknow-logitrack/$entorno.tfstate`"",
        "use_azuread_auth     = true",
        ""
    ) -join "`n"
    [System.IO.File]::WriteAllText((Join-Path $raiz "infra\envs\$entorno.backend.hcl"), $contenido, $utf8SinBom)
}

# Evidencia: configuración real leída de Azure, sin identificadores de la suscripción
$cfg = (Invoke-Az storage account show --name $cuenta --resource-group $GrupoRecursos -o json) -join "`n" | ConvertFrom-Json
$blob = (Invoke-Az storage account blob-service-properties show --account-name $cuenta --resource-group $GrupoRecursos -o json) -join "`n" | ConvertFrom-Json
$bloqueo = Invoke-Az lock show --name no-borrar-estado --resource-group $GrupoRecursos `
    --resource-name $cuenta --resource-type Microsoft.Storage/storageAccounts --query level -o tsv
$resumen = [pscustomobject]@{
    GrupoRecursos        = $GrupoRecursos
    Cuenta               = $cuenta
    Region               = $cfg.location
    Sku                  = $cfg.sku.name
    TlsMinimo            = $cfg.minimumTlsVersion
    SoloHttps            = $cfg.enableHttpsTrafficOnly
    AccesoPublicoBlobs   = $cfg.allowBlobPublicAccess
    LlavesCompartidas    = $cfg.allowSharedKeyAccess
    Versionado           = $blob.isVersioningEnabled
    BorradoSuaveBlobs    = "$($blob.deleteRetentionPolicy.days) días"
    BorradoSuaveConten   = "$($blob.containerDeleteRetentionPolicy.days) días"
    Contenedor           = $Contenedor
    Bloqueo              = $bloqueo
    RolUsuario           = $rol
    ClavesDeEstado       = "dataknow-logitrack/dev.tfstate, dataknow-logitrack/prod.tfstate"
}
# Sin espacios al final de las líneas: el hook trailing-whitespace de pre-commit los rechaza
$lineas = ($resumen | Format-List | Out-String) -split "`r?`n" | ForEach-Object { $_.TrimEnd() }
$texto = "Backend remoto de Terraform — $(Get-Date -Format 'yyyy-MM-dd HH:mm')`n" + ($lineas -join "`n").Trim("`n")
Write-Host $texto
[System.IO.File]::WriteAllText($evidencia, $texto + "`n", $utf8SinBom)
Write-Host "`nEvidencia guardada en $evidencia"

<#
.SYNOPSIS
    Verifica la suscripción de Azure antes de desplegar la Fase 2.

.DESCRIPTION
    Revisa la oferta de la suscripción, registra los proveedores de recursos que usa
    la solución, muestra las cuotas de vCPU y la disponibilidad de tamaños de VM para
    Databricks en las regiones que permite la política de la suscripción. Guarda el resultado en docs/evidencias/fase2/.
    No crea recursos ni muestra identificadores de la suscripción.

.EXAMPLE
    .\infra\bootstrap\00_verificar_suscripcion.ps1
    .\infra\bootstrap\00_verificar_suscripcion.ps1 -Region centralus
#>
param(
    # Región principal: oferta, proveedores y cuotas
    [string]$Region = "southcentralus",
    # Regiones que permite la política "Allowed resource deployment regions" de la suscripción
    [string[]]$Regiones = @("southcentralus", "centralus", "westus3", "westus", "canadacentral")
)
$ErrorActionPreference = "Stop"

# Servicios que crea Terraform en la Fase 2
$proveedores = @(
    "Microsoft.Storage", "Microsoft.KeyVault", "Microsoft.Sql",
    "Microsoft.DataFactory", "Microsoft.Databricks", "Microsoft.OperationalInsights",
    "Microsoft.Insights", "Microsoft.Consumption", "Microsoft.CostManagement",
    "Microsoft.Network", "Microsoft.Compute", "Microsoft.ManagedIdentity"
)

$raiz = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$salida = Join-Path $raiz "docs\evidencias\fase2\01_verificacion_suscripcion.txt"
New-Item -ItemType Directory -Force -Path (Split-Path $salida) | Out-Null
# UTF-8 sin BOM y sin espacios al final de las líneas (Format-Table rellena columnas con espacios
# y el hook trailing-whitespace de pre-commit rechaza el archivo)
$utf8SinBom = New-Object System.Text.UTF8Encoding($false)
[System.IO.File]::WriteAllText($salida, "Verificación de la suscripción — $(Get-Date -Format 'yyyy-MM-dd HH:mm') — región $Region`n", $utf8SinBom)

function Escribir([string]$titulo, $datos) {
    $tabla = ($datos | Format-Table -AutoSize -Wrap | Out-String) -split "`r?`n" | ForEach-Object { $_.TrimEnd() }
    $texto = "`n== $titulo ==`n" + ($tabla -join "`n").Trim("`n") + "`n"
    Write-Host $texto
    [System.IO.File]::AppendAllText($salida, $texto, $utf8SinBom)
}

# 1. Oferta y límite de gasto
$cuenta = az account show -o json | ConvertFrom-Json
$sub = az rest --method get --url "https://management.azure.com/subscriptions/$($cuenta.id)?api-version=2022-12-01" -o json | ConvertFrom-Json
Escribir "Suscripción" ([pscustomobject]@{
    Nombre        = $cuenta.name
    Oferta        = $sub.subscriptionPolicies.quotaId
    LimiteDeGasto = $sub.subscriptionPolicies.spendingLimit
    Estado        = $sub.state
})

# 2. Proveedores de recursos: se registran solo los que faltan
$filas = foreach ($p in $proveedores) {
    $estado = az provider show --namespace $p --query registrationState -o tsv
    if ($estado -ne "Registered") {
        az provider register --namespace $p --output none
        $estado = "$estado -> registrando"
    }
    [pscustomobject]@{ Proveedor = $p; Estado = $estado }
}
Escribir "Proveedores de recursos" $filas

# 3. Cuotas de vCPU (se filtra en PowerShell: az.cmd rompe los '|' de JMESPath)
$uso = az vm list-usage --location $Region -o json | ConvertFrom-Json
$cuotas = $uso |
    Where-Object { $_.name.value -match '^cores$|standardDSv2Family|standardDDSv5Family|standardFSv2Family' } |
    Select-Object @{ n = 'Cuota'; e = { $_.localName } }, @{ n = 'Uso'; e = { $_.currentValue } }, @{ n = 'Limite'; e = { $_.limit } }
Escribir "Cuotas de vCPU en $Region" $cuotas

# 4. Tamaños de 4 vCPU utilizables por región.
#    Una restricción de tipo Location bloquea el tamaño en toda la región; una de tipo Zone
#    solo en algunas zonas (Databricks no usa zonas por defecto, así que no lo bloquea).
#    Además el tamaño necesita cuota de al menos 4 vCPU en su familia y en el total regional.
#    --all incluye los tamaños restringidos; sin él, az los omite sin decir por qué.
$utilizables = foreach ($r in $Regiones) {
    Write-Host "Revisando tamaños en $r..."
    $usoR = az vm list-usage --location $r -o json | ConvertFrom-Json
    $totalR = ($usoR | Where-Object { $_.name.value -eq 'cores' }).limit
    $skusR = az vm list-skus --location $r --resource-type virtualMachines --all -o json | ConvertFrom-Json
    foreach ($s in $skusR) {
        $vcpu = ($s.capabilities | Where-Object { $_.name -eq 'vCPUs' }).value
        if ($vcpu -ne '4') { continue }
        if ($s.restrictions | Where-Object { $_.type -eq 'Location' }) { continue }
        $cuota = ($usoR | Where-Object { $_.name.value -eq $s.family }).limit
        if (-not $cuota -or [int]$cuota -lt 4 -or [int]$totalR -lt 4) { continue }
        $zonas = (($s.restrictions | Where-Object { $_.type -eq 'Zone' }).restrictionInfo.zones) -join ','
        [pscustomobject]@{
            Region            = $r
            Tamano            = $s.name
            MemoriaGB         = ($s.capabilities | Where-Object { $_.name -eq 'MemoryGB' }).value
            Familia           = $s.family
            CuotaFamilia      = $cuota
            CuotaTotal        = $totalR
            ZonasRestringidas = if ($zonas) { $zonas } else { 'Ninguna' }
        }
    }
}
if ($utilizables) {
    Escribir "Tamaños de 4 vCPU utilizables (sin restricción de región y con cuota)" ($utilizables | Sort-Object Region, Tamano)
} else {
    Escribir "Tamaños de 4 vCPU utilizables" ([pscustomobject]@{ Resultado = "Ninguno en: $($Regiones -join ', ')" })
}

Write-Host "`nResultado guardado en $salida"

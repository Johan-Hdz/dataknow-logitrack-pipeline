<#
.SYNOPSIS
    Ejecuta Terraform sobre un entorno con su backend y su archivo de variables.

.DESCRIPTION
    Con dos entornos, el error más común es inicializar el backend de uno y aplicar las
    variables del otro. Este script lo evita porque en cada ejecución:
      1. Toma la suscripción de la sesión de Azure CLI (ARM_SUBSCRIPTION_ID), sin escribirla en archivos.
      2. Ejecuta terraform init -reconfigure con envs/<entorno>.backend.hcl.
      3. Usa siempre envs/<entorno>.tfvars.
    plan guarda el plan en <entorno>.tfplan y apply aplica exactamente ese plan.

.EXAMPLE
    .\infra\tf.ps1 dev validate
    .\infra\tf.ps1 dev plan
    .\infra\tf.ps1 dev apply
    .\infra\tf.ps1 prod plan
    .\infra\tf.ps1 dev output
#>
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet("dev", "prod")]
    [string]$Entorno,

    [Parameter(Mandatory = $true, Position = 1)]
    [ValidateSet("init", "validate", "plan", "apply", "output", "destroy")]
    [string]$Accion
)
$ErrorActionPreference = "Stop"

function Invoke-Tf {
    & terraform @args
    if ($LASTEXITCODE -ne 0) { throw "Falló: terraform $($args -join ' ')" }
}

Push-Location $PSScriptRoot
try {
    $backend = "envs/$Entorno.backend.hcl"
    $variables = "envs/$Entorno.tfvars"
    $plan = "$Entorno.tfplan"

    if (-not (Test-Path $backend)) { throw "Falta $backend. Ejecuta infra\bootstrap\01_crear_backend.ps1." }
    if (-not (Test-Path $variables)) { throw "Falta $variables. Copia $variables.example a $variables y complétalo." }

    $env:ARM_SUBSCRIPTION_ID = az account show --query id -o tsv
    if ($LASTEXITCODE -ne 0 -or -not $env:ARM_SUBSCRIPTION_ID) { throw "No hay sesión de Azure CLI. Ejecuta az login." }

    Write-Host "== terraform init ($Entorno) ==" -ForegroundColor Cyan
    Invoke-Tf init -reconfigure -input=false "-backend-config=$backend"

    switch ($Accion) {
        "init" { }
        "validate" {
            Write-Host "== terraform fmt y validate ==" -ForegroundColor Cyan
            Invoke-Tf fmt -recursive
            Invoke-Tf validate
        }
        "plan" {
            Write-Host "== terraform plan ($Entorno) ==" -ForegroundColor Cyan
            Invoke-Tf plan -input=false "-var-file=$variables" "-out=$plan"
        }
        "apply" {
            if (-not (Test-Path $plan)) { throw "No hay plan guardado. Ejecuta primero: .\infra\tf.ps1 $Entorno plan" }
            Write-Host "== terraform apply ($Entorno) ==" -ForegroundColor Cyan
            Invoke-Tf apply -input=false $plan
            Remove-Item $plan
        }
        "output" { Invoke-Tf output }
        # destroy pide confirmación escrita ("yes") antes de borrar
        "destroy" { Invoke-Tf destroy "-var-file=$variables" }
    }
}
finally {
    Pop-Location
}

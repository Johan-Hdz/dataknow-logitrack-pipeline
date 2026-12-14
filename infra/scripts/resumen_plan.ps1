<#
.SYNOPSIS
    Resume un plan guardado de Terraform en una tabla legible (evidencia del paso 2.11).

.DESCRIPTION
    Lee infra/<entorno>.tfplan con "terraform show -json" y lista cada recurso con su acción y su
    nombre en Azure. No incluye ids de suscripción ni de tenant. Guarda el resultado en
    docs/evidencias/fase2/17_plan_<entorno>.txt y borra el plan para que no se aplique por error.

.EXAMPLE
    .\infra\tf.ps1 prod plan
    .\infra\scripts\resumen_plan.ps1 -Entorno prod
#>
param(
    [ValidateSet("dev", "prod")]
    [string]$Entorno = "prod"
)
$ErrorActionPreference = "Stop"

$raiz = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$plan = Join-Path $raiz "infra\$Entorno.tfplan"
$evidencia = Join-Path $raiz "docs\evidencias\fase2\17_plan_$Entorno.txt"
if (-not (Test-Path $plan)) { throw "No existe $plan. Ejecuta antes: .\infra\tf.ps1 $Entorno plan" }

$json = terraform "-chdir=$raiz\infra" show -json "$Entorno.tfplan"
if ($LASTEXITCODE -ne 0) { throw "terraform show falló" }
$datos = ($json -join "") | ConvertFrom-Json

$cambios = $datos.resource_changes | Where-Object { $_.change.actions -notcontains "no-op" -and $_.mode -eq "managed" }
$filas = $cambios | ForEach-Object {
    [pscustomobject]@{
        Accion  = ($_.change.actions -join "/")
        Tipo    = $_.type
        Recurso = $_.address
        Nombre  = if ($_.change.after -and $_.change.after.name) { $_.change.after.name } else { "-" }
    }
} | Sort-Object Tipo, Recurso

$conteo = $cambios | Group-Object { $_.change.actions -join "/" } |
    ForEach-Object { "$($_.Count) $($_.Name)" }

$tabla = ($filas | Format-Table -AutoSize | Out-String -Width 220) -split "`r?`n" | ForEach-Object { $_.TrimEnd() }
$texto = @(
    "Plan de Terraform — entorno $Entorno — $(Get-Date -Format 'yyyy-MM-dd HH:mm')",
    "Estado remoto: dataknow-logitrack/$Entorno.tfstate · Variables: envs/$Entorno.tfvars",
    "Resumen: $($conteo -join ', ') (sin apply: solo demuestra el segundo entorno)",
    ""
) + $tabla
$contenido = (($texto -join "`n").Trim("`n")) + "`n"

Write-Host $contenido
[System.IO.File]::WriteAllText($evidencia, $contenido, (New-Object System.Text.UTF8Encoding($false)))
Remove-Item $plan
Write-Host "Evidencia guardada en $evidencia; se borró $Entorno.tfplan para que no se aplique por error."

<#
.SYNOPSIS
    Resume los logs de ingesta Bronze de un día: filas, tamaño y duración por tabla.

.DESCRIPTION
    Lee operaciones/logs_ingesta/anio=/mes=/dia=/ y operaciones/errores_pipeline/ del Data Lake
    con la sesión de Azure CLI (Entra ID, sin llaves de Storage) y muestra:
      1. Una fila por tabla del lote indicado (por defecto, el más reciente del día) y el total.
      2. El resumen del lote (duración total), si el lote terminó con éxito.
      3. Los errores registrados ese día.
    Sirve para conciliar Bronze contra la fuente (paso 3.5) y para comprobar la carga
    incremental y la idempotencia (paso 3.6).

.EXAMPLE
    .\pipelines\bronze\resumen_ingesta.ps1
    .\pipelines\bronze\resumen_ingesta.ps1 -Fecha 2026-12-14
    .\pipelines\bronze\resumen_ingesta.ps1 -IdLote <RunId de Data Factory>
#>
param(
    # Fecha de ingesta (partición) en hora de Bogotá, UTC-5
    [string]$Fecha = (Get-Date).ToUniversalTime().AddHours(-5).ToString("yyyy-MM-dd"),
    [string]$IdLote,
    [string]$GrupoRecursos = "rg-dataknow-dev-cus"
)
$ErrorActionPreference = "Stop"

function Invoke-Az {
    $salida = & az @args
    if ($LASTEXITCODE -ne 0) { throw "Falló: az $($args -join ' ')" }
    $salida
}

# Cuenta del Data Lake: la única con espacio de nombres jerárquico en el grupo de recursos
# (Windows PowerShell 5.1 entrega el arreglo JSON como un solo objeto: se guarda antes de filtrar)
$cuentas = (Invoke-Az storage account list -g $GrupoRecursos -o json) -join "`n" | ConvertFrom-Json
$cuenta = ($cuentas | Where-Object { $_.isHnsEnabled }).name
if (-not $cuenta) { throw "No se encontró el Data Lake en $GrupoRecursos." }

$dia = [datetime]::ParseExact($Fecha, "yyyy-MM-dd", $null)
$particion = "anio={0:yyyy}/mes={0:MM}/dia={0:dd}" -f $dia
$temporal = New-Item -ItemType Directory -Path (Join-Path $env:TEMP "bronze_$(Get-Random)")

function Read-Registros([string]$Prefijo) {
    $blobs = (Invoke-Az storage blob list --account-name $cuenta --container-name operaciones `
        --prefix $Prefijo --auth-mode login -o json) -join "`n" | ConvertFrom-Json
    foreach ($blob in $blobs) {
        $local = Join-Path $temporal ([IO.Path]::GetFileName($blob.name))
        Invoke-Az storage blob download --account-name $cuenta --container-name operaciones `
            --name $blob.name --file $local --auth-mode login --no-progress -o none | Out-Null
        Get-Content $local -Encoding UTF8 | Where-Object { $_.Trim() } | ForEach-Object { $_ | ConvertFrom-Json }
    }
}

try {
    Write-Host "Data Lake: $cuenta · partición $particion" -ForegroundColor Cyan
    $logs = @(Read-Registros "logs_ingesta/$particion/")
    if ($logs.Count -eq 0) { throw "No hay logs de ingesta en operaciones/logs_ingesta/$particion/." }

    $tablas = $logs | Where-Object { $_.tabla }
    if (-not $IdLote) {
        $IdLote = ($tablas | Sort-Object registrado_utc -Descending | Select-Object -First 1).id_lote
    }
    $lote = $tablas | Where-Object { $_.id_lote -eq $IdLote }

    Write-Host "`n1. Lote $IdLote" -ForegroundColor Cyan
    $filas = $lote | Sort-Object { [long]$_.filas } -Descending | ForEach-Object {
        [pscustomobject]@{
            tabla       = $_.tabla
            estado      = $_.estado
            filas       = [long]$_.filas
            MB          = [math]::Round([long]$_.bytes / 1MB, 2)
            duracion_s  = [int]$_.duracion_s
            marca_desde = $_.marca_desde
            marca_hasta = $_.marca_hasta
        }
    }
    $filas | Format-Table -AutoSize
    $total = ($filas | Measure-Object filas -Sum).Sum
    Write-Host ("TOTAL: {0:N0} filas en {1} tablas, {2} MB" -f $total, @($filas).Count,
        [math]::Round(($filas | Measure-Object MB -Sum).Sum, 2))

    Write-Host "`n2. Resumen del lote" -ForegroundColor Cyan
    $resumen = $logs | Where-Object { -not $_.tabla -and $_.id_lote -eq $IdLote }
    if ($resumen) {
        $resumen | Select-Object estado, tablas, inicio_utc, fin_utc, duracion_total_s | Format-List
    } else {
        Write-Host "Sin resumen: el lote no terminó con éxito o sigue en ejecución." -ForegroundColor Yellow
    }

    Write-Host "3. Errores del día" -ForegroundColor Cyan
    $errores = @(Read-Registros "errores_pipeline/$particion/")
    if ($errores.Count -eq 0) {
        Write-Host "Ninguno."
    } else {
        $errores | Select-Object fecha_utc, id_lote, tabla, actividad, codigo_error, mensaje |
            Format-Table -AutoSize -Wrap
    }
}
finally {
    Remove-Item $temporal -Recurse -Force -ErrorAction SilentlyContinue
}

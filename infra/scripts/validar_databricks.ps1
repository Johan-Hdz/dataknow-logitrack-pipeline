<#
.SYNOPSIS
    Valida A3: que Databricks puede arrancar un clúster de nodo único de 4 vCPU (paso 2.10).

.DESCRIPTION
    1. Pide a Azure CLI un token de Entra ID para Azure Databricks (sin token personal de Databricks).
    2. Consulta los tipos de nodo que ofrece el workspace y elige el primero de la lista de
       candidatos que esté disponible; el primero es el output databricks_tipo_nodo de Terraform (tener cuota en Azure no garantiza que Databricks lo ofrezca).
    3. Elige la versión LTS más reciente de Databricks Runtime.
    4. Crea un clúster de nodo único, espera a que esté RUNNING y lo termina.
    5. Guarda el resultado en docs/evidencias/fase2/06_validacion_databricks.txt.
    Costo aproximado: unos minutos de una VM de 4 vCPU. El clúster se apaga solo a los 10 minutos
    aunque el script se interrumpa.

.EXAMPLE
    .\infra\scripts\validar_databricks.ps1
#>
param(
    [string[]]$Candidatos = @("Standard_D4ds_v4", "Standard_D4s_v3", "Standard_E4ds_v4"),
    [int]$EsperaMaximaMinutos = 15
)
$ErrorActionPreference = "Stop"
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12

$raiz = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$evidencia = Join-Path $raiz "docs\evidencias\fase2\06_validacion_databricks.txt"
$utf8SinBom = New-Object System.Text.UTF8Encoding($false)

# Id fijo de la aplicación de Azure Databricks en Entra ID (igual en todos los tenants)
$recursoDatabricks = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"

# El tipo de nodo parametrizado en Terraform (variable databricks_tipo_nodo) va primero
if (-not $PSBoundParameters.ContainsKey("Candidatos")) {
    # En Windows PowerShell 5.1, 2>$null con ErrorActionPreference=Stop detendría el script
    $ErrorActionPreference = "Continue"
    $nodoTerraform = terraform "-chdir=$raiz\infra" output -raw databricks_tipo_nodo 2>$null
    $ErrorActionPreference = "Stop"
    if ($LASTEXITCODE -eq 0 -and $nodoTerraform) {
        $Candidatos = @($nodoTerraform) + ($Candidatos | Where-Object { $_ -ne $nodoTerraform })
    }
}

$url = terraform "-chdir=$raiz\infra" output -raw databricks_url
if ($LASTEXITCODE -ne 0 -or -not $url) { throw "No se pudo leer databricks_url. Ejecuta antes .\infra\tf.ps1 dev init." }
$token = az account get-access-token --resource $recursoDatabricks --query accessToken -o tsv
if ($LASTEXITCODE -ne 0) { throw "No se pudo obtener el token de Entra ID. Ejecuta az login." }
$usuario = az account show --query user.name -o tsv
$cabeceras = @{ Authorization = "Bearer $token" }

function Invoke-Dbx([string]$metodo, [string]$ruta, $cuerpo = $null) {
    $params = @{ Method = $metodo; Uri = "$url$ruta"; Headers = $cabeceras; ContentType = "application/json" }
    if ($cuerpo) { $params.Body = ($cuerpo | ConvertTo-Json -Depth 6) }
    try { return Invoke-RestMethod @params }
    catch { throw "Databricks $metodo $ruta respondió: $($_.ErrorDetails.Message)" }
}

Write-Host "1/4 Tipos de nodo disponibles en el workspace"
$tipos = (Invoke-Dbx GET "/api/2.1/clusters/list-node-types").node_types
$disponibles = $tipos | Where-Object { $Candidatos -contains $_.node_type_id }
foreach ($c in $Candidatos) {
    $t = $disponibles | Where-Object { $_.node_type_id -eq $c }
    Write-Host ("   {0,-18} {1}" -f $c, $(if ($t) { "ofrecido ($($t.num_cores) núcleos, $([math]::Round($t.memory_mb / 1024)) GB)" } else { "no ofrecido" }))
}
$nodo = $Candidatos | Where-Object { $disponibles.node_type_id -contains $_ } | Select-Object -First 1
if (-not $nodo) { throw "Ningún candidato está en la lista de Databricks: $($Candidatos -join ', ')" }

Write-Host "2/4 Versión LTS más reciente de Databricks Runtime"
$versiones = (Invoke-Dbx GET "/api/2.1/clusters/spark-versions").versions |
    Where-Object { $_.name -match 'LTS' -and $_.key -notmatch 'ml|gpu|photon|aarch64' } |
    Sort-Object { [version](($_.key -split '\.x')[0] + '.0') } -Descending
$runtime = $versiones[0]
Write-Host "   $($runtime.name) ($($runtime.key))"

Write-Host "3/4 Creando clúster de nodo único con $nodo"
$definicion = @{
    cluster_name            = "validacion-a3"
    spark_version           = $runtime.key
    node_type_id            = $nodo
    num_workers             = 0
    autotermination_minutes = 10
    data_security_mode      = "SINGLE_USER"
    single_user_name        = $usuario
    spark_conf              = @{ "spark.databricks.cluster.profile" = "singleNode"; "spark.master" = "local[*, 4]" }
    custom_tags             = @{ ResourceClass = "SingleNode"; proyecto = "dataknow-logitrack" }
    azure_attributes        = @{ availability = "ON_DEMAND_AZURE" }
}
$id = (Invoke-Dbx POST "/api/2.1/clusters/create" $definicion).cluster_id
$inicio = Get-Date
do {
    Start-Sleep -Seconds 15
    $estado = Invoke-Dbx GET "/api/2.1/clusters/get?cluster_id=$id"
    $transcurrido = [int]((Get-Date) - $inicio).TotalSeconds
    Write-Host "   $($estado.state) ($transcurrido s)"
} while ($estado.state -in @("PENDING", "RESTARTING") -and $transcurrido -lt $EsperaMaximaMinutos * 60)

$resultado = if ($estado.state -eq "RUNNING") { "CUMPLE" } else { "NO CUMPLE" }
$motivo = if ($estado.termination_reason) { "$($estado.termination_reason.code): $($estado.termination_reason.parameters | ConvertTo-Json -Compress)" } else { "—" }

Write-Host "4/4 Terminando el clúster (queda en la lista como Terminated, sin costo)"
Invoke-Dbx POST "/api/2.1/clusters/delete" @{ cluster_id = $id } | Out-Null

$resumen = [pscustomobject]@{
    Workspace          = $url
    Region             = "centralus"
    TipoNodo           = $nodo
    Runtime            = $runtime.name
    Modo               = "Nodo único, SINGLE_USER, bajo demanda"
    EstadoAlcanzado    = $estado.state
    SegundosHastaListo = $transcurrido
    MotivoTerminacion  = $motivo
    ValidacionA3       = $resultado
}
$lineas = ($resumen | Format-List | Out-String) -split "`r?`n" | ForEach-Object { $_.TrimEnd() }
$texto = "Validación A3 — Databricks de nodo único — $(Get-Date -Format 'yyyy-MM-dd HH:mm')`n" + ($lineas -join "`n").Trim("`n") + "`n"
Write-Host $texto
[System.IO.File]::WriteAllText($evidencia, $texto, $utf8SinBom)
Write-Host "Evidencia guardada en $evidencia"
if ($resultado -ne "CUMPLE") { exit 1 }

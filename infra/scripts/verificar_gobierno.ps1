<#
.SYNOPSIS
    Verifica qué permiten tu tenant y tu suscripción para construir la Fase 5 (paso 5.1).

.DESCRIPTION
    Solo lectura, salvo una prueba opcional de creación de un grupo de Entra ID que se borra al
    terminar. Revisa, en este orden:
      1. Identidad de la sesión y roles de Azure sobre el grupo de recursos (quién tiene qué hoy).
      2. Entra ID: lectura del directorio y, si no usas -SinEscritura, creación y borrado de un
         grupo de seguridad de prueba. Decide cómo se modelan los tres roles (paso 5.2).
      3. Auditoría: tablas con datos en Log Analytics y política de auditoría de Azure SQL.
      4. Key Vault: RBAC, borrado suave y NOMBRES de secretos (nunca valores).
      5. Databricks: tu rol en el workspace, grupos, permisos del catálogo y esquemas de sistema
         (system.access.audit es la tabla de auditoría de Unity Catalog).
    Los correos y los ids se enmascaran antes de guardarse: la evidencia va a un repo público.
    Guarda el resultado en docs/evidencias/fase5/01_verificacion_gobierno.txt.

.EXAMPLE
    .\infra\scripts\verificar_gobierno.ps1
    .\infra\scripts\verificar_gobierno.ps1 -SinEscritura
#>
param(
    [string]$Entorno = "dev",
    [switch]$SinEscritura
)
$ErrorActionPreference = "Stop"
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12

$raiz = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$carpeta = Join-Path $raiz "docs\evidencias\fase5"
$evidencia = Join-Path $carpeta "01_verificacion_gobierno.txt"
$utf8SinBom = New-Object System.Text.UTF8Encoding($false)
New-Item -ItemType Directory -Force -Path $carpeta | Out-Null

$lineas = New-Object System.Collections.Generic.List[string]
function Escribir([string]$texto) { Write-Host $texto; $lineas.Add($texto) }
function Seccion([string]$titulo) { Escribir ""; Escribir "== $titulo =="; }

# Enmascara correos (j***@dominio) y GUID (primeros 8 caracteres) antes de mostrar o guardar
function Ocultar([string]$texto) {
    if (-not $texto) { return $texto }
    $texto = [regex]::Replace($texto, '([A-Za-z0-9])[A-Za-z0-9._\-+]*@', '$1***@')
    $texto = [regex]::Replace($texto, '\b([0-9a-fA-F]{8})-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b', '$1-****')
    return $texto
}

# Ejecuta un bloque; si falla, registra el error y sigue con la siguiente comprobación
function Comprobar([string]$nombre, [scriptblock]$bloque) {
    try {
        $salida = & $bloque
        Escribir ("[OK]    $nombre")
        foreach ($l in @($salida)) { if ($null -ne $l -and "$l" -ne "") { Escribir ("         " + (Ocultar "$l")) } }
    }
    catch {
        Escribir ("[FALLA] $nombre")
        Escribir ("         " + (Ocultar ("$($_.Exception.Message)" -replace "\s+", " ")))
    }
}

# Azure CLI: devuelve la salida como texto y lanza error si el código de salida no es 0
function Invoke-Az {
    $previo = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    $salida = & az @args 2>&1 | ForEach-Object { "$_" }
    $codigo = $LASTEXITCODE
    $ErrorActionPreference = $previo
    if ($codigo -ne 0) { throw ("az " + ($args[0..1] -join " ") + " falló: " + (($salida | Select-Object -First 3) -join " ")) }
    return $salida
}

function Invoke-Rest([string]$url, [string]$token) {
    try { return Invoke-RestMethod -Method GET -Uri $url -Headers @{ Authorization = "Bearer $token" } -ContentType "application/json" }
    catch {
        $detalle = $_.ErrorDetails.Message
        if (-not $detalle) { $detalle = $_.Exception.Message }
        throw "GET $url respondió: $detalle"
    }
}

function Leer-Output([string]$nombre) {
    $previo = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    $valor = terraform "-chdir=$raiz\infra" output -raw $nombre 2>$null
    $codigo = $LASTEXITCODE
    $ErrorActionPreference = $previo
    if ($codigo -ne 0 -or -not $valor) { throw "No se pudo leer el output '$nombre'. Ejecuta .\infra\tf.ps1 $Entorno init." }
    return $valor
}

Escribir "Verificación de gobierno y seguridad — paso 5.1"
Escribir ("Fecha: " + (Get-Date -Format "yyyy-MM-dd HH:mm") + " (hora local)  Entorno: $Entorno  Modo: " + $(if ($SinEscritura) { "solo lectura" } else { "lectura + prueba de grupo de Entra ID" }))

# ---------------------------------------------------------------------------------------------
Seccion "1. Identidad y roles de Azure"
$grupoRecursos = $null
Comprobar "Sesión de Azure CLI" {
    $c = Invoke-Az account show --query "{usuario:user.name, tipo:user.type, tenant:tenantId, suscripcion:name}" -o json | ConvertFrom-Json
    "usuario     = $($c.usuario)"
    "tipo        = $($c.tipo)"
    "tenant      = $($c.tenant)"
    "suscripción = $($c.suscripcion)"
}
Comprobar "Grupo de recursos desde Terraform" {
    $script:grupoRecursos = Leer-Output "grupo_recursos"
    "grupo = $script:grupoRecursos"
}
Comprobar "Asignaciones de rol en el grupo de recursos (quién tiene qué hoy)" {
    if (-not $script:grupoRecursos) { throw "Sin grupo de recursos" }
    $json = Invoke-Az role assignment list --resource-group $script:grupoRecursos --include-inherited --query "[].{tipo:principalType, rol:roleDefinitionName, ambito:scope}" -o json
    $filas = ($json -join "") | ConvertFrom-Json
    "total = $(@($filas).Count)"
    $filas | Group-Object tipo, rol | Sort-Object Name | ForEach-Object { "{0,3} x {1}" -f $_.Count, $_.Name }
}

# ---------------------------------------------------------------------------------------------
Seccion "2. Entra ID (define cómo se crean los tres roles)"
Comprobar "Leer tu usuario y el directorio" {
    $yo = Invoke-Az ad signed-in-user show --query "{upn:userPrincipalName, tipo:userType}" -o json | ConvertFrom-Json
    "usuario = $($yo.upn) ($($yo.tipo))"
    $n = (Invoke-Az ad group list --top 5 --query "length(@)" -o tsv) -join ""
    "lectura de grupos = permitida (devolvió $n de hasta 5)"
}
if ($SinEscritura) {
    Escribir "[OMITIDO] Creación de un grupo de prueba (-SinEscritura)"
}
else {
    Comprobar "Crear y borrar un grupo de seguridad de prueba" {
        $nombre = "grp-dataknow-prueba-5-1"
        $id = (Invoke-Az ad group create --display-name $nombre --mail-nickname "grpdataknowprueba51" --query id -o tsv) -join ""
        try { "creación = permitida" }
        finally { Invoke-Az ad group delete --group $id | Out-Null }
        "borrado   = permitido (el grupo de prueba ya no existe)"
    }
}

# ---------------------------------------------------------------------------------------------
Seccion "3. Auditoría de accesos"
Comprobar "Tablas con datos en Log Analytics (últimos 30 días)" {
    $espacio = Leer-Output "log_analytics_customer_id"
    $token = (Invoke-Az account get-access-token --resource "https://api.loganalytics.io" --query accessToken -o tsv) -join ""
    $cuerpo = @{ query = "union withsource=Tabla * | where TimeGenerated > ago(30d) | summarize Filas=count() by Tabla | order by Tabla asc" } | ConvertTo-Json
    $r = Invoke-RestMethod -Method POST -Uri "https://api.loganalytics.io/v1/workspaces/$espacio/query" -Headers @{ Authorization = "Bearer $token" } -ContentType "application/json" -Body $cuerpo
    $cols = $r.tables[0].columns.name
    foreach ($f in $r.tables[0].rows) { "{0,-40} {1,10}" -f $f[[array]::IndexOf($cols, "Tabla")], $f[[array]::IndexOf($cols, "Filas")] }
}
Comprobar "Política de auditoría de Azure SQL" {
    $servidor = (Leer-Output "sql_servidor_fqdn").Split(".")[0]
    $j = Invoke-Az sql server audit-policy show --resource-group $script:grupoRecursos --name $servidor --query "{estado:state, logAnalytics:isAzureMonitorTargetEnabled}" -o json | ConvertFrom-Json
    "estado = $($j.estado); hacia Log Analytics = $($j.logAnalytics)"
}

# ---------------------------------------------------------------------------------------------
Seccion "4. Key Vault"
Comprobar "Configuración del Key Vault" {
    $kv = Leer-Output "key_vault_nombre"
    $j = Invoke-Az keyvault show --name $kv --query "{rbac:properties.enableRbacAuthorization, borradoSuave:properties.enableSoftDelete, proteccionPurga:properties.enablePurgeProtection, redPublica:properties.publicNetworkAccess}" -o json | ConvertFrom-Json
    "RBAC = $($j.rbac); borrado suave = $($j.borradoSuave); protección de purga = $($j.proteccionPurga); red pública = $($j.redPublica)"
}
Comprobar "Nombres de secretos (solo nombres, nunca valores)" {
    $kv = Leer-Output "key_vault_nombre"
    $nombres = (Invoke-Az keyvault secret list --vault-name $kv --query "[].name" -o tsv)
    if (-not $nombres) { "sin secretos" } else { $nombres }
}

# ---------------------------------------------------------------------------------------------
Seccion "5. Databricks y Unity Catalog"
$url = $null; $tokenDbx = $null
Comprobar "Token de Entra ID para Databricks" {
    $script:url = (Leer-Output "databricks_url").TrimEnd("/")
    $script:tokenDbx = (Invoke-Az account get-access-token --resource "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d" --query accessToken -o tsv) -join ""
    "workspace = $script:url"
}
Comprobar "Tu rol en el workspace (SCIM /Me)" {
    $me = Invoke-Rest "$script:url/api/2.0/preview/scim/v2/Me" $script:tokenDbx
    "usuario = $($me.userName)"
    "grupos  = " + ((@($me.groups) | ForEach-Object { $_.display }) -join ", ")
    "roles   = " + ((@($me.roles) | ForEach-Object { $_.value }) -join ", ")
}
Comprobar "Grupos del workspace" {
    $g = Invoke-Rest "$script:url/api/2.0/preview/scim/v2/Groups" $script:tokenDbx
    foreach ($x in @($g.Resources)) { "{0} (miembros: {1})" -f $x.displayName, @($x.members).Count }
}
Comprobar "Usuarios del workspace" {
    $u = Invoke-Rest "$script:url/api/2.0/preview/scim/v2/Users?count=20" $script:tokenDbx
    "total = $($u.totalResults)"
    foreach ($x in @($u.Resources)) { $x.userName }
}
$catalogo = "logitrack_$Entorno"
Comprobar "Permisos del catálogo $catalogo" {
    $p = Invoke-Rest "$script:url/api/2.1/unity-catalog/permissions/catalog/$catalogo" $script:tokenDbx
    foreach ($a in @($p.privilege_assignments)) { "{0}: {1}" -f $a.principal, ($a.privileges -join ", ") }
}
Comprobar "Esquemas de sistema del metastore (auditoría, linaje)" {
    $m = Invoke-Rest "$script:url/api/2.1/unity-catalog/metastore_summary" $script:tokenDbx
    "metastore = $($m.name); región = $($m.region); nivel de privilegios = $($m.privilege_model_version)"
    $s = Invoke-Rest "$script:url/api/2.1/unity-catalog/metastores/$($m.metastore_id)/systemschemas" $script:tokenDbx
    foreach ($x in @($s.schemas)) { "{0,-14} {1}" -f $x.schema, $x.state }
}

Escribir ""
Escribir "Fin de la verificación."
[IO.File]::WriteAllLines($evidencia, $lineas, $utf8SinBom)
Write-Host ""
Write-Host "Guardado en $evidencia" -ForegroundColor Green

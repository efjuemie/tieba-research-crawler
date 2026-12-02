$ErrorActionPreference = 'Stop'

$projectRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$safeRoot = (Resolve-Path -LiteralPath (Join-Path $projectRoot '.local\postgresql')).Path
$dataDirectory = [IO.Path]::GetFullPath((Join-Path $safeRoot 'lease-test-data-20261202'))
$expectedDataDirectory = [IO.Path]::GetFullPath((Join-Path $safeRoot 'lease-test-data-20261202'))
$postgresBin = Join-Path $projectRoot '.local\postgresql\pgsql\bin'
$pgCtl = Join-Path $postgresBin 'pg_ctl.exe'
$psql = Join-Path $postgresBin 'psql.exe'
$hostAddress = '127.0.0.1'
$port = 55432
$role = 'postgres'

$safeRootPrefix = $safeRoot.TrimEnd([IO.Path]::DirectorySeparatorChar, [IO.Path]::AltDirectorySeparatorChar) + [IO.Path]::DirectorySeparatorChar
if ($dataDirectory -ne $expectedDataDirectory -or -not $dataDirectory.StartsWith($safeRootPrefix, [StringComparison]::OrdinalIgnoreCase)) {
    throw 'Refusing cleanup because the resolved data directory is outside the task-owned clone root.'
}
foreach ($requiredPath in @($dataDirectory, $pgCtl, $psql)) {
    if (-not (Test-Path -LiteralPath $requiredPath)) {
        throw "Required isolated-clone path is missing: $requiredPath"
    }
}

$identity = & $psql -h $hostAddress -p $port -U $role -d postgres -X -A -t -F '|' -c `
    "SELECT inet_server_port(), current_setting('data_directory')"
if ($LASTEXITCODE -ne 0) {
    throw 'Could not verify the PostgreSQL clone identity; no cleanup was performed.'
}
$identityParts = $identity.Trim() -split '\|', 2
if (
    $identityParts.Count -ne 2 -or
    [int]$identityParts[0] -ne $port -or
    [IO.Path]::GetFullPath($identityParts[1]) -ne $dataDirectory
) {
    throw 'The endpoint does not match the task-owned port and data directory; no cleanup was performed.'
}

$active = & $psql -h $hostAddress -p $port -U $role -d postgres -X -A -t -c `
    "SELECT count(*) FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND backend_type<>'autovacuum worker' AND datname IN ('tieba_data_lease_test','tieba_data_lease_audit_test')"
if ($LASTEXITCODE -ne 0 -or [int]$active.Trim() -ne 0) {
    throw 'Isolated clone still has active connections; finish validation before cleanup.'
}

& $pgCtl -D $dataDirectory status
if ($LASTEXITCODE -ne 0) {
    throw 'Could not verify that the isolated PostgreSQL clone is running; no files were removed.'
}
& $pgCtl -D $dataDirectory stop -m fast -w
if ($LASTEXITCODE -ne 0) {
    throw 'Could not stop the isolated PostgreSQL clone; no files were removed.'
}
& $pgCtl -D $dataDirectory status
if ($LASTEXITCODE -ne 3) {
    throw 'The isolated PostgreSQL clone is not confirmed stopped; no files were removed.'
}

$targets = @(
    (Join-Path $safeRoot 'lease-snapshot-20261202.dump'),
    (Join-Path $safeRoot 'lease-restore-20261202.log'),
    (Join-Path $safeRoot 'lease-restore-20261202-retry.log'),
    (Join-Path $safeRoot 'lease-test-postgres-20261202.log')
)
foreach ($target in $targets) {
    $resolvedTarget = [IO.Path]::GetFullPath($target)
    if (-not $resolvedTarget.StartsWith($safeRoot + [IO.Path]::DirectorySeparatorChar, [StringComparison]::OrdinalIgnoreCase)) {
        throw "Refusing to remove a path outside the task-owned clone root: $resolvedTarget"
    }
}

if (Test-Path -LiteralPath $dataDirectory) {
    Remove-Item -LiteralPath $dataDirectory -Recurse -Force
    Write-Output "removed=$dataDirectory"
}
foreach ($target in $targets) {
    if (Test-Path -LiteralPath $target -PathType Leaf) {
        Remove-Item -LiteralPath $target -Force
        Write-Output "removed=$target"
    }
}
Write-Output 'Production PostgreSQL on port 5432 was not queried or stopped.'

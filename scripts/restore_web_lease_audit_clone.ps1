$ErrorActionPreference = 'Stop'

$projectRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$postgresBin = Join-Path $projectRoot '.local\postgresql\pgsql\bin'
$dataDirectory = Join-Path $projectRoot '.local\postgresql\lease-test-data-20261202'
$archivePath = Join-Path $projectRoot '.local\postgresql\lease-snapshot-20261202.dump'
$auditDatabase = 'tieba_data_lease_audit_test'
$hostAddress = '127.0.0.1'
$port = 55432
$role = 'postgres'

$createdb = Join-Path $postgresBin 'createdb.exe'
$pgRestore = Join-Path $postgresBin 'pg_restore.exe'
$psql = Join-Path $postgresBin 'psql.exe'
foreach ($requiredPath in @($createdb, $pgRestore, $psql, $archivePath, $dataDirectory)) {
    if (-not (Test-Path -LiteralPath $requiredPath)) {
        throw "Required isolated-clone path is missing: $requiredPath"
    }
}

$clusterIdentity = & $psql -h $hostAddress -p $port -U $role -d postgres -X -A -t -F '|' -c `
    "SELECT inet_server_port(), current_setting('data_directory')"
if ($LASTEXITCODE -ne 0) {
    throw 'Could not verify the local PostgreSQL clone identity.'
}
$identityParts = $clusterIdentity.Trim() -split '\|', 2
if ($identityParts.Count -ne 2 -or [int]$identityParts[0] -ne $port) {
    throw 'The PostgreSQL endpoint does not match the expected isolated port.'
}
if ([IO.Path]::GetFullPath($identityParts[1]) -ne [IO.Path]::GetFullPath($dataDirectory)) {
    throw 'The PostgreSQL endpoint does not use the expected isolated data directory.'
}

$existing = & $psql -h $hostAddress -p $port -U $role -d postgres -X -A -t -c `
    "SELECT 1 FROM pg_database WHERE datname='$auditDatabase'"
if ($LASTEXITCODE -ne 0) {
    throw 'Could not inspect the audit database catalog.'
}
$existingText = ''
if ($null -ne $existing) {
    $existingText = [string]$existing
}
if (-not [string]::IsNullOrWhiteSpace($existingText)) {
    throw "Refusing to overwrite existing audit database $auditDatabase."
}

& $createdb -h $hostAddress -p $port -U $role -T template0 $auditDatabase
if ($LASTEXITCODE -ne 0) {
    throw 'Could not create the isolated audit database.'
}

& $pgRestore --exit-on-error --no-owner --no-acl -h $hostAddress -p $port -U $role -d $auditDatabase $archivePath
if ($LASTEXITCODE -ne 0) {
    throw 'Snapshot restore failed; the audit database was left for inspection.'
}

& $psql -h $hostAddress -p $port -U $role -d postgres -X -v ON_ERROR_STOP=1 -c `
    "ALTER DATABASE $auditDatabase SET default_transaction_read_only = on"
if ($LASTEXITCODE -ne 0) {
    throw 'Could not set the audit database default transaction to read-only.'
}

$auditIdentity = & $psql -h $hostAddress -p $port -U $role -d $auditDatabase -X -A -t -F '|' -c `
    "SELECT current_database(), inet_server_port(), current_setting('transaction_read_only'), pg_database_size(current_database())"
if ($LASTEXITCODE -ne 0) {
    throw 'Could not verify the restored audit database.'
}
$auditParts = $auditIdentity.Trim() -split '\|', 4
if (
    $auditParts.Count -ne 4 -or
    $auditParts[0] -ne $auditDatabase -or
    [int]$auditParts[1] -ne $port -or
    $auditParts[2] -ne 'on'
) {
    throw 'The restored database failed its name, port, or transaction_read_only check.'
}

Write-Output "database=$auditDatabase port=$port transaction_read_only=$($auditParts[2]) size_bytes=$($auditParts[3])"

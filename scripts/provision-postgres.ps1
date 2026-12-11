# Run from Windows PowerShell. The default Compose project is shared with MinIO.
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$directory = Join-Path $root '.local-postgres'
$secretNames = 'pg_admin', 'construction_writer', 'construction_cdc'
$volume = docker volume ls --filter 'name=^lakehouse_construction_postgres_data$' --format '{{.Name}}'
if ($LASTEXITCODE) { throw 'Cannot inspect PostgreSQL volume.' }
if ($volume -eq 'lakehouse_construction_postgres_data') {
    foreach ($name in $secretNames) {
        if (!(Test-Path -LiteralPath (Join-Path $directory $name) -PathType Leaf)) {
            throw "Existing database volume is missing its local $name file. Restore it from backup."
        }
    }
}
$null = [IO.Directory]::CreateDirectory($directory)
$identity = [Security.Principal.WindowsIdentity]::GetCurrent().User
$acl = New-Object Security.AccessControl.DirectorySecurity
$acl.SetAccessRuleProtection($true, $false)
$rule = New-Object Security.AccessControl.FileSystemAccessRule($identity, 'FullControl', 'ContainerInherit,ObjectInherit', 'None', 'Allow')
$acl.SetAccessRule($rule)
# Apply the access rules only. Reapplying audit policy needs privileges a
# normal Docker Desktop user does not have.
[IO.Directory]::SetAccessControl($directory, $acl)

# CreateNew prevents races or replacement of an existing secret on a rerun.
$rng = [Security.Cryptography.RandomNumberGenerator]::Create()
try {
    foreach ($name in $secretNames) {
        $path = Join-Path $directory $name
        if (Test-Path -LiteralPath $path) {
            if ((Get-Item -LiteralPath $path).Length -eq 0) { throw "Empty secret file: $name" }
            continue
        }
        $bytes = New-Object byte[] 32
        $rng.GetBytes($bytes)
        $encoded = [Text.Encoding]::ASCII.GetBytes([Convert]::ToBase64String($bytes))
        $stream = [IO.File]::Open($path, 'CreateNew', 'Write', 'None')
        try { $stream.Write($encoded, 0, $encoded.Length) } finally { $stream.Dispose() }
    }
} finally { $rng.Dispose() }

$compose = Join-Path $root 'docker/docker-compose.yml'
docker compose -f $compose up -d --no-deps --wait postgres
if ($LASTEXITCODE) { throw 'PostgreSQL startup failed.' }
docker compose -f $compose exec -T --user postgres postgres psql -X -v ON_ERROR_STOP=1 -d construction --single-transaction -f /opt/construction/bootstrap.sql
if ($LASTEXITCODE) { throw 'Bootstrap failed. The database transaction was rolled back.' }

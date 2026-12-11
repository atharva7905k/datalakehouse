$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$compose = Join-Path $root 'docker/docker-compose.yml'
$url = 'http://connect:8083/connectors/construction-postgres/config'
$config = Get-Content -Raw -LiteralPath (Join-Path $root 'cdc/connect/postgres.json')

docker compose -f $compose exec -T --user postgres postgres psql -X -q -v ON_ERROR_STOP=1 -d construction --single-transaction -f /opt/construction/prepare-cdc.sql
if ($LASTEXITCODE) { throw 'Could not prepare the publication tables.' }

# The tracked JSON contains a provider reference. Suppress the REST response
# body since Connect can return configuration in both success and error bodies.
$config | docker compose -f $compose exec -T connect curl -fsS --max-time 60 -o /dev/null -X PUT -H 'Content-Type: application/json' --data-binary '@-' $url
if ($LASTEXITCODE) { throw 'Connector registration failed.' }
$statusUrl = 'http://connect:8083/connectors/construction-postgres/status'
for ($i = 0; $i -lt 60; $i++) {
    $raw = docker compose -f $compose exec -T connect curl -fsS --max-time 5 $statusUrl
    if (!$LASTEXITCODE) {
        $status = $raw | ConvertFrom-Json
        if ($status.connector.state -eq 'RUNNING' -and $status.tasks.Count -eq 1 -and $status.tasks[0].state -eq 'RUNNING') {
            Write-Output 'construction-postgres and task 0 are running.'
            return
        }
        if ($status.connector.state -eq 'FAILED' -or $status.tasks.state -contains 'FAILED') {
            throw 'Connector or task failed. Inspect a redacted task diagnostic.'
        }
    }
    Start-Sleep -Seconds 1
}
throw 'Timed out waiting for the CDC task.'

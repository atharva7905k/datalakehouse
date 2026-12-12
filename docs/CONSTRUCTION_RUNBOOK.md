# Construction lakehouse · Live demonstration

**Continuous capture:** the restricted simulator writes synthetic transactions to PostgreSQL. Debezium reads the logical replication slot and sends committed changes to three single-partition Kafka topics. The connector keeps capturing while the simulator is stopped.

**Manual publication:** a bounded Bronze consumer stores each Kafka record in MinIO and registers it in SQLite before committing its offset. Silver uses DuckDB to rebuild three current-state and three history Parquet files at a quiescent cut. Gold publishes a single Iceberg snapshot from one validated Silver manifest. Each Streamlit session reads one snapshot with a dedicated read-only identity. Dashboard refresh performs only a read.

## Start or resume

Use Windows PowerShell from the repository root with Docker Desktop (Linux containers), Compose, the existing Python 3.14 virtual environment and its matching DuckDB httpfs extension. Keep the two SQLite catalogs, Docker volumes, ignored MinIO environment file and ACL-protected service credentials together when restoring an existing installation. The exact historical acceptance IDs below belong to this installation.

```powershell
$py = '.\.venv\Scripts\python.exe'
$compose = 'docker/docker-compose.yml'
docker compose -f $compose --profile construction up -d --no-recreate --wait
docker compose -f $compose --profile construction ps
docker compose -f $compose exec -T connect curl -fsS http://connect:8083/connectors/construction-postgres/status
Invoke-RestMethod http://127.0.0.1:9000/minio/health/ready
```

Expect four running services, healthy PostgreSQL/Kafka/Connect, and one RUNNING connector/task. Connect REST stays inside Compose. Start the dashboard in a separate terminal if port 8501 is idle:

```powershell
.\.venv\Scripts\python.exe -B -m streamlit run dashboard/app.py
```

Open [the dashboard](http://127.0.0.1:8501) and expand **Snapshot details**. To demonstrate the final cut without generating data, run the read-only acceptance below, filter to Mumbai, then select **Sim stage9-demo 1**. It has one sold floor, INR 7,433,102.50 booked revenue and zero unsold inventory. November 2026 shows the sale in the IST monthly figures.

**First installation on an isolated lakehouse:** the [design and provisioning guide](DESIGN.md#stage-1-operation) covers the base telemetry environment, database bootstrap, pinned Kafka/Connect services and initial connector registration. With the base lakehouse venv ready, install `construction/requirements.txt` and `dashboard/requirements.txt`. Bring up MinIO and initialize buckets with `python -m ingestion.minio_client` and the application schema with `python catalog/init_catalog.py`. Run `scripts/provision-postgres.ps1`, start Kafka and Connect, then run `scripts/register_connector.ps1` once. Run the four Python provisioning scripts for Bronze, Silver, Gold and the dashboard using the same venv. Capture the initial snapshot before generating the demo. The base environment has a known aiobotocore/botocore pin conflict; this validation used the existing working venv.

## Run a bounded scenario

The recorded run used the following preview. It is safe to show again:

```powershell
$scenario = @('run', '--run-id', 'stage9-demo', '--seed', '1', '--events', '9',
              '--interval', '0', '--start-at', '2026-11-01T09:00:00+05:30')
& $py -B -m construction.simulate @scenario --preview
```

For a **new live write**, choose a fresh run label and a business-time window with unused city/rate timestamps. The last milestone must already be in the past. Preview first, confirm the planned rate will be in effect at the sale, then execute:

```powershell
$label = 'demo-' + (Get-Date -Format 'yyyyMMdd-HHmmss')
$startAt = [DateTimeOffset]::Now.AddDays(-45).ToString('o')
$scenario = @('run', '--run-id', $label, '--seed', '1', '--events', '9',
              '--interval', '1', '--start-at', $startAt)
& $py -B -m construction.simulate @scenario --preview
# Execute once when ready to commit the previewed activity.
& $py -B -m construction.simulate @scenario
```

Save the printed receipts. The recorded run created Mumbai project 9 on November 1, added card 26 at INR 7,750/sq ft on November 5, started floor 34 on November 11, completed it on November 16 and booked it on November 17. Card 27 raised the city rate to INR 7,950 on November 21. The planned second floor (35) was cancelled November 25. All dates are IST. The booking remains **959.11 × 7,750 = INR 7,433,102.50**. Mumbai's existing 3,120 unsold sq ft now use 7,950 instead of 4,875, raising the portfolio pipeline valuation by INR 9,594,000. All pre-existing source rows retained their values.

## Advance the dashboard

1. Open the dashboard before publication to retain the prior snapshot in that session. Wait for the simulator to exit and for the expected Kafka ends. This scenario advances the floor, project and rate-card ends by 7, 1 and 2 respectively, including a null tombstone after the floor delete.

   ```powershell
   docker compose -f $compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic 'buildco\.construction\..*'
   & $py -B -m construction.bronze
   ```

2. Require `complete: true` and the expected committed ends. Keep the writer paused. Silver checks the replication fence, connector, source identity, durable offsets, histories and every current PostgreSQL row. Stop on a command failure.

   ```powershell
   $silverJson = & $py -B -m construction.silver
   if ($LASTEXITCODE) { throw 'Silver publication failed' }
   $silver = $silverJson | ConvertFrom-Json
   $silver | Select-Object run_id, reporting_at
   & $py -B -m construction.gold --run-id $silver.run_id
   if ($LASTEXITCODE) { throw 'Gold publication failed' }
   ```

3. Change a filter in the existing browser session and inspect the pinned ID. Click **Refresh snapshot** and check the new ID, timestamp, INR, lifecycle and monthly charts. A complete project selection expands to include newly published projects. Explicit subsets and empty selections remain filtered.

## Verified Stage 9 cut

| Check | Stage 8 | Stage 9 |
|---|---:|---:|
| Projects / floors / rate cards | 6 / 17 / 9 | 7 / 18 / 11 |
| Planned / under construction / completed-unsold / sold | 3 / 3 / 3 / 8 | 3 / 3 / 3 / 9 |
| Kafka exclusive ends, floors / projects / rate cards | 42 / 6 / 9 | 49 / 7 / 11 |
| Bronze objects / catalog rows / consumer lag | 57 / 57 / 0 | 67 / 67 / 0 |
| Booked sales INR | 71,187,965.25 | 78,621,067.75 |
| Construction progress / sales conversion | 11/17 · 8/11 | 12/18 · 9/12 |
| Historical completion / unsold pipeline INR | 89,943,965.25 / 64,740,000 | 97,377,067.75 / 74,334,000 |
| Completed-unsold value INR | 21,372,500 | 24,539,750 |
| Average construction / completion-to-sale days | 74.727273 / 45.625000 | 68.916667 / 40.666667 |
| Iceberg snapshot / rows | 2761326161700259977 / 860 | 4146768503111080404 / 946 |

The new Silver run is `5386a1b2f9942ec19a381088428c1ed117daceb1a5652e41dc8d3e13c1466957`, reporting at **2026-12-12 22:46:07.183775 IST**. The six files contain 7/18/11 current projects/floors/cards and 7/49/11 historical records. The new floor topic offsets 42–48 contain create, start, create, completion, sale, delete and tombstone in order. November booked INR 7,433,102.50; growth is unavailable because October booked zero. December is month-to-date. Mumbai booked INR 35,017,518.50, Bengaluru INR 32,943,549.25 and Pune INR 10,660,000.00.

For this exact cut, run:

```powershell
& $py -B tests/construction/stage9.py
```

The test compares all Gold metrics and components with an independent PostgreSQL calculation, verifies Kafka/Bronze/Silver identity and bytes, reconciles current rows, reopens all three Silver/Gold publications, exercises the dashboard refresh across the actual snapshots and checks reader permissions. Earlier stage acceptance scripts target their own historical counts.

**Repeatability demonstration** on the paused, unchanged source:

```powershell
& $py -B -m construction.bronze
& $py -B -m construction.bronze --replay
& $py -B -m construction.silver --report-at '2026-12-12T17:16:07.183775+00:00'
& $py -B -m construction.gold --run-id '5386a1b2f9942ec19a381088428c1ed117daceb1a5652e41dc8d3e13c1466957'
```

At acceptance these returned zero new Bronze records, 67 verified replay records, the same six Silver hashes and the same Gold snapshot. Full Kafka replay requires retained records from offset zero. An ordinary Silver invocation picks a new reporting instant.

## Recovery and shutdown

| Symptom | Operator action |
|---|---|
| Interrupted simulator or duplicate label | Inspect receipts and committed project/floor/card IDs. Each action commits independently. Continue only the missing business actions after inspection. |
| Missing Kafka tail or incomplete Silver cut | Stop writes, check connector/task status, slot health and topic ends. Rerun Bronze against the same group, then Silver. A connector can still be catching up when Bronze first reaches zero lag. |
| Conflicting Bronze object, expired unprocessed offsets or changed topic UUID | Preserve the objects, slot, catalog and group checkpoints. Inspect source identity and the last contiguous durable offset before choosing recovery. |
| Gold or dashboard refresh interrupted | Retry Gold with the same Silver run ID to repair lineage. A failed dashboard refresh retains the previous complete session view. Check scoped reader access and the reporting timestamp. |
| Local service unavailable | Check Compose health, loopback ports and the existing volume/credential set. Keep secret files and resolved container environments out of diagnostic output. |

For a demo pause, let the bounded simulator and Bronze consumer exit. Leave PostgreSQL, Kafka, Connect, MinIO and the dashboard running. For an intentional host shutdown, finish the cut, stop the dashboard with Ctrl+C, then use `docker compose -f docker/docker-compose.yml --profile construction stop`. Resume with the startup commands and verify the connector, stored ends and snapshot identity.

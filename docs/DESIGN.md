# Construction CDC lakehouse

**Stage 0 · Design freeze.** A local demonstration for a construction company operating projects in several Indian cities. All projects, floor activity, rates and sales are synthetic. The starting point is branch `cdc-usecase` at tag `v1-telemetry` (commit `f6f1b5b`). The owner smoke-tested MinIO, DuckDB, Iceberg and the media checksum at that baseline.

## Data flow and ownership

**PostgreSQL → Debezium on Kafka Connect → Kafka → Python consumer → MinIO Bronze → DuckDB Silver Parquet → Iceberg Gold → Streamlit.**

PostgreSQL owns business facts. Debezium captures an initial consistent snapshot and subsequent WAL changes. A manually invoked simulator writes only to PostgreSQL. Python ingestion, DuckDB transforms, PyIceberg and Streamlit run on the Windows host in a virtual environment. Each step can be run and inspected independently.

| Existing component | Construction use |
|---|---|
| Digest-pinned MinIO, Compose bridge `lakehouse_net`, volume `lakehouse_minio_data` | Reuse the service, volume and three configured buckets. Reserve `construction/` inside Bronze and Silver. Keep the existing host MinIO endpoint. |
| Application SQLite DB, `catalog/lakehouse_catalog.db` | Add `cdc_events` for the Bronze inventory and `cdc_runs` for published transforms and their input references. Construction metadata stays out of `telemetry_batches` and `media_assets`. Existing object-key lineage and FastAPI routes keep their current meaning. |
| boto3 helper and DuckDB `httpfs` connection | Reuse path-style S3 access with construction-scoped credentials. DuckDB reads registered Bronze objects and writes Parquet. Provision the matching `httpfs` extension during setup for offline runs. |
| PyIceberg SQL catalog, `iceberg/iceberg_catalog.db`, and Gold warehouse | Reuse the catalog configuration. Use namespace `construction_gold` and an explicit table location under the Gold bucket's `construction/` prefix. The telemetry materializer appends to `lakehouse_gold.system_health` and is a separate entry point. |

Telemetry Gold assumes every Silver row in `telemetry_batches` has one of three metric types. Sharing that table would break the existing job. Construction jobs must open the existing catalogs additively, use separate object keys and avoid invoking telemetry transformations or bucket administration.

## Operational model

Use a PostgreSQL `construction` schema, stable primary keys, `timestamptz` for instants, canonical city names and exact decimal types for areas, rates and money. Store instants in UTC and apply `Asia/Kolkata` for reporting dates. Seed, for example, Pune, Mumbai and Bengaluru, with more than one project in a city and a city rate change between two sales.

| Table | Keys, facts and constraints |
|---|---|
| `projects` | Immutable `project_id` PK, nonempty `project_name`, canonical `city`, `created_at`. Unique city/name pair. City is immutable because it controls historical valuation. Restrict deletion of referenced projects. |
| `floors` | Immutable `floor_id` PK and `project_id` FK, unique `(project_id, floor_number)`, positive `area_sqft NUMERIC(12,2)`, `status`, `created_at`, `construction_started_at`, `completed_at`, `sold_at`. Freeze area by completion. A sold row also stores the selected rate card FK and booked INR amount. |
| `rate_cards` | Stable `rate_id` PK, canonical `city`, positive `inr_per_sqft NUMERIC(14,2)`, `effective_from`. Unique `(city, effective_from)`. Cards are append-only. Each city's next card closes the previous effective interval. |

Enforce the lifecycle in the database. Insert as `planned`, then allow one forward transition at a time through `under_construction`, `completed` and `sold`. Require exactly the milestone timestamps reached by the current status, in chronological order from creation, with no future actual milestones. Preserve reached timestamps. Allow hard deletion of planned or under-construction floors for cancellation. Disallow deletion of completed or sold floors, reuse of a cancelled ID, and rewriting a booking. Use generated IDs and restrict client writes to protected columns. Seed through the same transitions.

At booking, select the project city's card with greatest `effective_from <= sold_at`. The unique constraint resolves ties. In the same transaction store the card ID and `round(area_sqft × inr_per_sqft, 2)`. Reject the sale atomically if there is no card. Serialize card changes and bookings per city so a concurrent insert has a defined order. Even a subsequently entered backdated card cannot reprice that booking. Completion and pipeline values below are **estimates** and may reflect a newly supplied historical card. This distinction matters when reconciling sales with today's inventory.

## Event handling and publication

1. **Capture.** Publish exactly the three source tables with stable primary keys, an explicitly created publication, `pgoutput`, a named logical slot and a single connector. Use one single-partition topic per table for the demo. Keep the topic prefix, partition count, connector identity and slot stable. Use JSON key/value converters with a documented envelope format. Preserve snapshot reads (`r`), creates (`c`), updates (`u`), deletes (`d`) and Kafka null-value tombstones. A delete needs the entity key even when PostgreSQL emits only the old key.
2. **Bronze identity.** One immutable object per Kafka record is practical at demo scale. Key it as `construction/<topic>/<partition>/<offset>.json` within the Bronze bucket, using the allowlisted topic and canonical unsigned decimal numbers. Store original key/value bytes losslessly (base64, with a distinct null), ordered headers including duplicates, Kafka timestamp/type, topic, partition and offset. The envelope retains source table, operation, LSN, snapshot marker and available timestamps. Keep capture metadata deterministic across retries.
3. **Commit protocol.** Disable automatic offset commits and process each partition in delivery order. Conditionally create the object, or verify its contents against the replayed record. Register bucket/key and digest in SQLite with a unique `(topic, partition, offset)` and unique object location. An existing identical registration succeeds. A mismatch halts that partition. After the SQLite transaction commits, synchronously commit the **next** offset for the persisted prefix. A crash before upload replays the record, a crash after upload repairs the missing catalog row, and a crash after registration verifies both before committing. A rebalance or failed commit follows the same replay path. Never silently skip malformed records or reset expired offsets to latest. A recreated topic can reuse offsets and requires a distinct source identity/prefix and explicit recovery.
4. **Silver.** At a bounded demo refresh, pause the simulator, wait for the initial snapshot and capture of the last source change, then record Kafka end offsets (exclusive) for each topic. Require the Bronze consumer to have durably processed through that cut. Defer publication if catch-up or cross-table consistency is uncertain. Rebuild from registered records within the cut. Within each entity's single topic partition, offset gives a deterministic order even when timestamps tie. Apply `r/c/u` using the after-image, remove on `d`, and record tombstones without applying a second delete. Fail on unrecognised schemas or invalid relationships. Snapshot rows establish the initial known state and cannot reconstruct earlier edits.
5. **Silver outputs and lineage.** Write current projects, floors and cards plus entity history as Parquet under `construction/runs/<run_id>/`. History retains key, operation, available before/after values, offset, source LSN and source time, including cancelled entities. Capture time measures pipeline activity. Floor milestones and card effective dates drive business calculations. Derive the run ID from source cut, transform version and reporting instant. Publish the run in SQLite only after every output validates. Store input topic ranges, Bronze inventory references, output paths and counts. Unpublished partial runs are invisible to readers and retryable.
6. **Gold.** For the small dataset, build one typed metric table (`construction_gold.metrics`) with metric name, reporting grain, city/project/month keys where applicable, decimal value, unit, eligible and missing counts, reporting instant and Silver run ID. Validate unique metric/grain keys, then use one atomic Iceberg full-table overwrite from that Silver run. An empty valid result must also replace stale rows. Serialize Gold writers. Record the committed snapshot ID in `cdc_runs`; on retry reconcile against the run ID in snapshot metadata before publishing again. A crash leaves the dashboard on a complete snapshot. Streamlit reads one pinned snapshot per refresh and displays its reporting instant.

## Dashboard metric contract

Use a single recorded reporting instant **T** at the quiescent cut, covering all accepted business activity through T. Current counts exclude deleted floors. Include projects with zero floors. Sales are booked values in INR, distinct from recognised accounting revenue. Estimates and booked amounts use INR rounded to paise per floor before summing. Display totals with units. For an empty eligible set a count or monetary sum is zero. If any eligible floor lacks its required rate, the affected monetary total is unavailable and carries a missing-floor count. Ratios with a zero denominator and means with no eligible durations are unavailable.

| Metric | Definition at the selected grain |
|---|---|
| Projects and floors by city | Count distinct current project IDs and distinct current floor IDs separately. Include projects with no matching floor. |
| Construction progress by project | 100 × (completed + sold floor count) / all current floors in the project. Floor-weighted. |
| Lifecycle counts | Count current floors once under their latest status, by city and project. |
| Completed construction value | Sum area × city rate effective at each floor's completion instant for completed **and sold** floors. Estimated property value in INR. |
| Booked sales value | Sum immutable booked INR amounts for sold floors, once per floor. Booking date is `sold_at`. |
| Unsold pipeline value | Sum current area × city rate effective at T for all planned, under-construction and completed-unsold floors. Includes completed inventory. |
| Completed but unsold inventory | Count floors currently completed, and sum their estimated INR value using area and city rate at T. |
| Sales conversion | 100 × sold floors / (completed-unsold + sold floors). This measures conversion of completed stock. |
| Monthly booked sales and growth | Group booked INR by local month of sale. Fill empty months with zero within the reporting window. Growth = 100 × (current − previous) / previous for consecutive **closed** months. First month, zero prior sales and open-month growth are unavailable. Label open-month totals month-to-date. |
| Average construction duration | Mean elapsed days from start to completion over completed and sold floors, one observation per floor. |
| Average completion-to-sale duration | Mean elapsed days from completion to booking over sold floors. Both durations use elapsed seconds / 86,400. Flag invalid or missing milestones and omit those observations from the mean. |

## Local operations and security

- Extend the existing Compose project and bridge. Keep MinIO's loopback ports 9000/9001 and host FastAPI 8000. Proposed additional loopback ports are PostgreSQL 5432 for the simulator, Kafka 9092 for the consumer and Streamlit 8501. Use a separate internal Kafka listener advertised by service name. Keep the KRaft controller and Connect REST internal. Perform connector administration from the Compose network with redacted output.
- Use one PostgreSQL instance, one combined KRaft broker/controller and one Connect worker. Persist PostgreSQL and Kafka in separate named volumes. Set Kafka internal topic replication factors to one for this topology. Start with bounded JVM heaps (broker 512 MiB, Connect 512 MiB), small batches and one consumer. Validate memory headroom on 16 GB Windows/Docker Desktop. No orchestrator, schema registry or distributed compute service is required.
- Select the PostgreSQL major, Debezium Connect image and Kafka broker as a compatible set before Stage 1 provisioning. Check upstream support, image provenance, platform and registry digest. Record selected tags and verified digests in Compose. Avoid floating tags and speculative Python upgrades. Add a PostgreSQL driver for the simulator, one Kafka consumer library and Streamlit only at their respective stages. Check them against the existing venv pins.
- Bootstrap with a separate owner credential. Grant the writer only required business operations. Grant the CDC login replication, connection, schema usage and snapshot SELECT on published tables. The owner manages the publication. Disable connector publication auto-creation. Keep secrets in ignored local files or mounted secrets, restrict host file access, and use Connect config-provider references. Avoid secrets in tracked examples, URIs, CLI arguments, logs and connector responses. Scope construction storage access to its prefixes, including required Iceberg metadata. Preserve the existing clients' configuration defaults.
- Use delete retention on data topics, initially seven days and 256 MiB per partition, with tombstones captured in Bronze. Compact Connect's internal state topics separately. Monitor consumer lag, earliest retained offsets, free disk and slot-retained WAL. Start with a finite slot WAL budget (e.g. 1 GiB); checkpoint timing can allow overshoot. Pause the simulator and restore capture before limits are exhausted. If offsets expire or the slot is invalidated, mark the gap, preserve Bronze and require explicit approval for a new snapshot and reconciliation. A fresh snapshot recovers current state only. [PostgreSQL replication settings](https://www.postgresql.org/docs/current/runtime-config-replication.html) · [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- Disable Streamlit usage telemetry (`browser.gatherUsageStats=false`). Use unprivileged containers without Docker socket mounts. Preserve volumes, catalogs and snapshots. Volume removal, slot resets, destructive recovery, Git pushes and remote changes require explicit approval.
- The bridge and host are trusted. Loopback binding limits external access but local processes can reach published ports. Single-node storage, plain local transport and local secret files leave availability, encryption, multi-user access control and disaster recovery outside this demo's guarantees.

## Implementation stages and gates

File paths below are proposed. Each stage depends on the gates listed and uses its own synthetic fixtures. Regression checks run alongside the new path.

| Stage and dependencies | Expected files and scope | Acceptance and failure recovery |
|---|---|---|
| 0 · Design | `docs/DESIGN.md` | Review the contracts and approve Stage 1. The baseline tag identifies the regression reference. |
| 1 · PostgreSQL (0) | Extend `docker/docker-compose.yml` and blank `.env.example`; add `postgres/{roles,schema,seed}.sql` and a PowerShell provisioning entry point. Provision volume, roles, logical WAL settings, publication, constraints and multi-city history. | Verify bindings/grants, lifecycle and valuation with the tests below. Apply schema/seed transactionally with an explicit rerun path for an existing volume. A failed bootstrap must be diagnosable without recreating the database. |
| 2 · Kafka and Connect (1) | Extend Compose; add worker config under `cdc/connect/`. Configure KRaft, listeners, retention, internal topics and persistent worker state. | Host and internal clients each reach the advertised listener. Restart cleanly and verify topic data/worker state persist. On resource or listener failure stop new writes and correct configuration in place. |
| 3 · Connector (1–2) | `cdc/connect/postgres.json` template and `scripts/register_connector.ps1`. Register scoped connector using injected secrets. | Verify snapshot, insert, update, delete and tombstone for synthetic keys, and connected slot/publication. Restart Connect and verify continuation. Reuse connector name, slot and offsets on retry. Surface lag or invalidation. |
| 4 · Simulator (1, 3) | `construction/simulate.py` and scoped driver dependency. Provide explicit commands for project creation, milestones, rates, sales and early cancellation. | Run a known sequence across two cities. Invalid transitions roll back. Report affected IDs and committed state so a user can resolve an interrupted command before retrying. |
| 5 · Bronze (2–4) | `construction/bronze.py`, `catalog/init_cdc.py`, scoped Kafka client dependency. Implement persistence, registration and offset commits. | Compare raw source bytes/metadata for every operation, including nulls. Interrupt after upload and after registration. Replay must yield one verified object and registration per identity. Conflicts or gaps stop consumption. |
| 6 · Silver (5) | `construction/silver.py` and DuckDB SQL in `construction/sql/silver/`. Materialize current state, history and manifest. | Compare keys, statuses and counts to the paused source. Verify snapshot/update ordering, cancellation history and tombstones. Interrupt a write; readers still resolve the prior published run. Repeat the same cut and compare outputs. |
| 7 · Gold (6) | `construction/gold.py` and metric SQL in `construction/sql/gold/`. Overwrite the single metric table. | Hand-reconcile two sales straddling a rate change, zero-floor progress, uncovered estimates, empty months and zero denominators. Rerun the same cut and interrupt around commit; counts/INR stay identical. |
| 8 · Dashboard (7) | `dashboard/app.py`, Streamlit configuration and scoped dependency. Show city/project filters, metric units, coverage and snapshot time. | Reconcile displayed metrics to one Gold snapshot. Compute filtered ratios from counts. Show empty, unavailable and stale states explicitly. Verify loopback bind and disabled usage telemetry. |
| 9 · Verification (1–8) | Focused tests under `tests/construction/`, PowerShell smoke checks and README/runbook updates. | Exercise cold setup, persistent restart, replay and reconciliation. Smoke-test original telemetry Bronze/Silver/Gold, FastAPI, telemetry Iceberg and media checksum round trip. Audit ports, grants, secrets, images and resource use. On failure retain inputs and previous published snapshots for diagnosis. |

### Stage 1 acceptance tests

1. Start only the approved database addition alongside existing MinIO. Verify the PostgreSQL host binding is loopback, the container is unprivileged, its volume is distinct, and existing MinIO objects are readable. Inspect safe configuration fields without dumping resolved environment variables.
2. Verify logical WAL settings, slot/sender capacity and exact publication membership. Exercise writer DML and CDC snapshot reads under their actual roles. Assert denied DDL, publication ownership changes and CDC business writes. Verify credentials are absent from tracked changes and command output.
3. Apply bootstrap and seed twice, then restart against the same volume. IDs, row counts, rate history and milestone values must persist. Confirm seed coverage across cities, projects, lifecycle statuses and rate periods.
4. In rollback-only fixtures, reject orphan floors, duplicate floor numbers per project, duplicate effective rates per city, nonpositive values, invalid or skipped statuses and out-of-order dates. Verify early cancellation succeeds and completed/sold deletion fails.
5. Book sales before and exactly at a rate boundary, including a same-time rate in another city. Verify exact INR amounts and card IDs. Insert a later or backdated card and confirm previous bookings retain their amounts. Missing-rate booking must fail without advancing the floor. Exercise simultaneous booking and rate insertion in one city.

## Approved assumptions and aggregation

Each synthetic floor supports one immutable, full-floor sale at the applicable city rate. Partial sales, discounts, refunds and reversals are excluded. The operator pauses writes before each manual refresh. Continuous dashboard updates are outside the approved scope.

Gold must store additive components at non-overlapping reporting grains. For progress and conversion, sum the eligible numerator and denominator separately under the active filters, then divide. For durations, sum elapsed seconds and the corresponding observation counts before dividing and converting to days. Monthly growth uses the two filtered monthly booking totals. Never aggregate percentages or averages by averaging the displayed values.

## Stage 1 operation

The selected combination is PostgreSQL 17 (official Debian Bookworm image pinned in Compose), Kafka broker and Connect 4.1.0, and Debezium 3.3.2.Final with `pgoutput`. The release matrix lists PostgreSQL 17 and the release notes identify the tested Kafka version. Kafka and Connect image digest verification belongs to Stage 2. [Debezium 3.3 test matrix](https://debezium.io/releases/3.3/) · [Release notes](https://debezium.io/releases/3.3/release-notes)

From the repository root in Windows PowerShell, run `.\scripts\provision-postgres.ps1`. It generates three independent credentials once in the ACL-restricted, Git-ignored `.local-postgres/` directory. Keep those files with the database volume when backing up. MinIO continues to use the existing local `.env`. A missing credential for an initialized volume must be restored from backup. The script starts only PostgreSQL and applies the versioned bootstrap in one transaction. Repeat runs skip the applied migration and preserve subsequent business edits.

Run `python -B tests/construction/stage1.py` against the quiescent Stage 1 seed. The checks use real TCP role logins and rollback-only business transactions. PostgreSQL identity sequences can advance during rollback. Use `--fingerprint` to compare all business rows before and after repeat provisioning and a PostgreSQL-only restart. The bootstrap uses the container's postgres OS user with peer authentication. Host clients use SCRAM. A logical replication login is sensitive because PostgreSQL grants replication capability at cluster scope. This dedicated local cluster contains only synthetic construction data.

## Stage 2 operation

From the repository root, start the broker and distributed worker with `docker compose -f docker/docker-compose.yml up -d --wait kafka connect`. Both images are pinned to the registry digests for the selected releases. Windows clients use `127.0.0.1:9092`. Containers on the Compose bridge use `kafka:29092`. The controller uses port 9093 on the bridge. Connect serves its API at `http://connect:8083` inside that network.

The single broker/controller stores KRaft metadata, data topics and the worker's three compacted state topics on `lakehouse_construction_kafka_data`. Keep its cluster ID with the volume. Ordinary data topics use one partition, a seven-day retention period and a 256 MiB per-partition limit with 32 MiB segments. Both JVMs have a 512 MiB maximum heap. The worker mounts only the existing CDC secret and its directory config provider is restricted to `/run/secrets`. The trusted local Kafka listeners use plaintext. No connector or replication slot is needed to start the worker.

Run `python -B tests/construction/stage2.py --restart` while the worker is empty. This creates or reuses `stage2-smoke`, writes one synthetic record, gracefully stops the worker, restarts the broker, and checks the record, cluster ID, topic IDs, host metadata and worker readiness. The smoke topic follows normal retention. For internal REST inspection use `docker compose -f docker/docker-compose.yml exec -T connect curl -fsS http://connect:8083/connectors`.

## Stage 3 operation

Run `.\scripts\register_connector.ps1` from the repository root. The owner checks the publication and sets full replica identity on its three tables in one transaction. This records the previous row for updates and deletes and adds WAL proportional to those rows. The connector authenticates as `construction_cdc` through the worker's mounted secret provider. The script submits only the provider reference and suppresses the configuration response.

Keep the connector name `construction-postgres`, slot `construction_cdc_v1`, publication `construction_pub`, and topic prefix `buildco` stable. Initial registration snapshots the seed. Subsequent starts use the retained `pgoutput` slot and Connect offsets. Each table emits one schema-bearing JSON key/value stream, with decimal fields encoded as exact strings. The complete business topic allowlist is:

- `buildco.construction.projects` keyed by `project_id`
- `buildco.construction.floors` keyed by `floor_id`
- `buildco.construction.rate_cards` keyed by `rate_id`

All three have one partition. Stage 2 test topics, including `stage2-smoke` and `manual-stage2-test`, are outside this allowlist. A floor cancellation produces a delete envelope followed by a Kafka null value with the same key.

Run `python -B tests/construction/stage3.py` against the quiescent seed while the snapshot is retained. It compares snapshot keys and values with PostgreSQL, creates and advances a disposable floor, rolls back separate test writes, and cancels the floor while capture is stopped. It resumes the task and checks the checkpoint, complete event sequence, unchanged seed fingerprints and active slot. The committed fixture history remains in Kafka and identity sequences advance. Monitor `pg_replication_slots` for activity, `wal_status`, `confirmed_flush_lsn`, retained bytes from `restart_lsn` and `safe_wal_size` under the 1 GiB slot budget.

**Initial acceptance run.** The snapshot contained 4 projects, 15 floors and 5 rate cards. Test floor 24 was created and cancelled while planned. Its attempted start used wall-clock time slightly later than the transaction timestamp permitted by the existing constraint, so the update was rejected. The corrected test used the transaction timestamp. Floor 26 was created at 123.45 sq ft, moved to under construction, and cancelled during connector downtime. Its create, update, delete and tombstone occupy offsets 18–21 of floor partition 0. The three seed tables matched their original fingerprints afterward. IDs 25 and 27 were allocated by rolled-back inserts. None of these four test IDs remains in PostgreSQL.

**Independent manual verification.** Project 1 briefly held floor ID 28, floor number 999, with an area of 1,234.56 sq ft. Its create, delete and tombstone were recorded on `buildco.construction.floors`, partition 0, at offsets 22, 23 and 24 respectively. The cancellation returned PostgreSQL to the original 15 floors.

## Stage 4 operation

From the repository root in PowerShell, use the project virtual environment. The simulator connects to PostgreSQL on loopback as `construction_writer`, reading that role's existing ignored secret file. Psycopg is its only direct dependency. Each action is one parameterized SQL statement in its own transaction. Debezium captures the commits.

```powershell
.\.venv\Scripts\python.exe -m pip install -r construction/requirements.txt
.\.venv\Scripts\python.exe construction/simulate.py run --run-id demo-west --seed 11 --events 9 --interval 1 --start-at 2025-01-01T00:00:00Z --preview
```

Remove `--preview` to commit the displayed activity. A nine-action cycle creates a project and rate card, adds two floors, advances the first through start, completion and sale, adds a later city rate, and cancels the other floor. Further cycles rotate through the three cities in seeded order. The event limit can stop a cycle partway. PostgreSQL generates IDs, selects the booking rate and computes the immutable amount.

The same label, seed, event count and explicit first business timestamp reproduce the same **plan**. Generated primary keys depend on database state. When omitted, the start time is calculated relative to the current UTC time so every milestone is already in the past. Business dates advance independently of the real-time delay between commits. Use a fresh label and distinct city/rate effective instants for each new execution. Rate cards apply city-wide, including to estimates for other projects during their effective period.

Ctrl+C asks the simulator to finish any statement in flight and exit before the next write. Each receipt contains the committed row, including its ID; the final line reports the committed count. A connection loss at commit can leave the result unknown. Inspect the named project and its rows before retrying. A duplicate run label is rejected before further writes.

For one explicit transaction, invoke `project --city CITY --name NAME`, `rate --city CITY --price INR_PER_SQFT`, `floor --project-id ID --number N --area SQFT`, or one of `start`, `complete`, `sell`, `cancel` with `--floor-id ID`. All commands except cancellation accept a timezone-aware `--at` business timestamp. Ineligible transitions and cancellations report a failure.

Run `tests/construction/stage4.py --run-id LABEL --start-at TIMESTAMP` using the same virtual environment on a quiescent source with the connector running. The test leaves its two projects, two sold floors and four rate cards available for inspection. It reconciles every receipt against the database and the three Kafka streams, including delete tombstones. Pick an unused historical window for the two test cycles, which begin 70 days apart.

### Stage 4 acceptance history

The acceptance run used label `acceptance-s4` and a first business timestamp of 2025-06-01 00:00 UTC. Dates below are UTC in 2025. Each column records nine committed statements. All original seed rows retained their values.

| Operation | Bengaluru · project 7 | Mumbai · project 8 |
|---|---|---|
| Project created | Jun 1, `Sim acceptance-s4-a 1` | Aug 10, `Sim acceptance-s4-b 1` |
| City rate added | Jun 3, card 21, ₹10,275/sq ft | Aug 11, card 23, ₹4,800/sq ft |
| Floor 1 planned | Jun 8, ID 29, 1,981.27 sq ft | Aug 14, ID 31, 2,257.17 sq ft |
| Construction started | Jun 12, ID 29 | Aug 15, ID 31 |
| Floor 2 planned | Jun 17, ID 30, 2,189.79 sq ft | Aug 17, ID 32, 1,822.13 sq ft |
| Construction completed | Jun 19, ID 29 | Aug 20, ID 31 |
| Sale booked | Jun 20, ID 29, card 21, ₹20,357,549.25 | Aug 21, ID 31, card 23, ₹10,834,416.00 |
| Later city rate added | Jun 24, card 22, ₹10,375/sq ft | Aug 24, card 24, ₹4,875/sq ft |
| Planned floor cancelled | ID 30 deleted | ID 32 deleted |

PostgreSQL ended with 6 projects, 17 floors and 9 rate cards. Both booked amounts retained their original rates. On partition 0, project offsets 4–5, rate offsets 5–8 and floor offsets 25–38 reconciled to the 18 commits and two cancellation tombstones. The Bengaluru run reached its nine-event bound. The Mumbai run received SIGINT after commit nine of a planned eighteen. The simulator exited with zero active simulator database sessions.

**Independent manual verification.** Project 1 briefly held floor 33, number 999, at 1,500.50 sq ft. Its create, delete and tombstone occupy floor partition 0 offsets 39, 40 and 41. Following cancellation the source held 6 projects, 17 floors, 9 rate cards and 8 sold floors with INR 71,187,965.25 in booked sales. Exclusive Kafka ends were 42 for floors, 6 for projects and 9 for rate cards.

## Stage 5 operation

Install the scoped construction requirements into the project venv. On initial setup, run `scripts/provision_bronze.py` with that interpreter. It uses the existing MinIO container's client to create a dedicated access key and saves it in the existing ACL-protected, Git-ignored local secret directory. The writer can list the Bronze construction prefix and get/put objects under the three allowed topic/partition paths. It has no delete or bucket-administration grant. The consumer loads only its scoped key.

From the repository root, run `.\.venv\Scripts\python.exe -m construction.bronze` to catch up to the three exclusive end offsets observed at startup, then exit. Group `construction-bronze-v1` uses the host listener. `--max-records N` bounds a partial run. Ctrl+C finishes the current persistence step. Repeat the command to continue. Use `--replay` for full byte verification while the beginning offsets are zero. Replay never lowers the group's checkpoints.

Objects live in `lakehouse-bronze/construction/<topic>/0/<offset>.json`. The canonical JSON stores the full cluster/topic identity, Kafka position, timestamp and type, leader epoch, base64 key/value, and ordered headers with distinct empty and null values. The writer uses conditional create. Existing bytes must match on retry. This is application-level immutability on the existing bucket. The SQLite application catalog binds full topic UUIDs in `cdc_sources` and registers each position, byte count, object location and SHA-256 in `cdc_events`. Startup checks the entire registered inventory, a deliberate tradeoff for this small local dataset.

On storage or catalog failure, restore availability and rerun with the same group, catalog, volume and topic IDs. An identical unregistered next object can be adopted; a registered event awaiting a Kafka commit can be verified and acknowledged. A conflicting object, missing registered record, changed source or invalid offset range stops ingestion. Preserve evidence and reconcile the discrepancy before continuing.

**Accepted baseline.** All three beginning offsets were zero. Partition 0 contained 42 floor records, 6 project records and 9 rate-card records. All 57 objects and rows reconciled byte-for-byte with an independent Kafka read. The recovery drills injected an HTTP 503 on the writer path and interrupted processing on either side of the SQLite registration. The durable floor object at offset 0 was reused. A clean restart processed zero records; replay verified 57. For the existing baseline run `tests/construction/stage5.py` for read-only reconciliation, or `--safety-only` for isolated mismatch tests. The `--first-capture` drills are exclusively for a fresh, empty baseline.

## Stage 6 operation

With the simulator and Bronze consumer stopped, run `.\.venv\Scripts\python.exe -B scripts/provision_silver.py` once, then `.\.venv\Scripts\python.exe -B -m construction.silver`. The Silver key can read the construction Bronze streams and read/create objects under the Silver bucket's `construction/runs/` prefix. It has no Bronze write, delete or telemetry grant. Use the same virtual environment and Compose project as Stage 5.

Silver checks the source transaction snapshot, writer activity, replication-slot receipt through the sampled WAL position, the running connector's durable checkpoint, Kafka cluster/topic UUIDs and the inactive Bronze group's committed offsets. PostgreSQL restricts visibility of replication feedback. One fixed read-only query uses the existing local owner/peer route for that check. Business rows are read through a read-only CDC-role connection. The job verifies the complete Bronze prefix and its SQLite inventory, compares every still-retained Kafka record with the registered hash, and repeats cut checks before publication. A source change or incomplete cut aborts the refresh.

DuckDB selects the latest non-tombstone event by topic offset for each primary key. A latest delete removes the entity from current state. History keeps both that delete and the subsequent null-valued Kafka record. Schema checks and before/after continuity run before publication. Every current field is compared with PostgreSQL; constraints and booking amounts are checked independently. For a streamed sale, only rates visible by its source position are eligible. A sold snapshot row carries its stored booking card and amount. Its pre-snapshot edit history is unavailable.

| Parquet output | Fields and types |
|---|---|
| `projects` | `project_id BIGINT`, project name and city strings, UTC creation timestamp |
| `floors` | Floor and project IDs as BIGINT, floor number as INTEGER, `area_sqft DECIMAL(12,2)`, status string, creation/start/completion/sale timestamps, nullable booked rate ID and `booked_inr DECIMAL(26,2)` |
| `rate_cards` | BIGINT rate ID, city string, `inr_per_sqft DECIMAL(14,2)`, effective-from timestamp |
| `projects_history`, `floors_history`, `rate_cards_history` | Entity ID, operation, nullable typed before/after structs, topic/partition/offset, Kafka/source/capture timestamps, source LSN, transaction ID, snapshot flag, envelope metadata JSON, Bronze object key and SHA-256 |

Timestamps use microsecond precision and UTC. The envelope metadata preserves original high-resolution event timestamps. Convert a business instant using `timezone('Asia/Kolkata', sold_at)` before grouping by local date or month. The July 1 midnight IST seed sales round-trip as June 30 at 18:30 UTC.

Each run writes six deterministically ordered, Zstandard-compressed Parquet files below `construction/runs/<run_id>/`. The run ID hashes the cut, input inventory digest, transform version and reporting instant. Supply the prior manifest's `--report-at` to reproduce it. Each file is read back, compared with its DuckDB relation, conditionally created in MinIO and byte-verified. SQLite publishes the manifest in one transaction in `cdc_runs` only after all six outputs and final cut checks pass. Read the latest manifest with `SELECT manifest_json FROM cdc_runs ORDER BY reporting_at DESC, run_id DESC LIMIT 1`. Unpublished files are invisible to this query and reusable on retry. File digests, sizes, counts, buckets, keys and source ranges are in the manifest.

After the first successful build, run `.\.venv\Scripts\python.exe -B tests/construction/stage6.py` against the paused Stage 5 baseline. Acceptance retained two published reporting instants over the same source cut to exercise failed publication and recovery. Each contains 6 current projects, 17 floors, 9 cards and 57 history rows, taking 30,062 bytes across six files. Floor status counts are 3 planned, 3 under construction, 3 completed and 8 sold. Booked sales total INR 71,187,965.25. Cancelled floor IDs 24, 26, 28, 30, 32 and 33 appear only in history.

## Stage 7 · Gold business analytics

Run `.\.venv\Scripts\python.exe -B scripts/provision_gold.py` once. The publisher can read construction Silver runs, read/write construction Gold table objects, and list the table's metadata prefix for PyArrow existence checks. Run `.\.venv\Scripts\python.exe -B -m construction.gold` for the latest published Silver manifest, or pass `--run-id` for a specific manifest. The build verifies the six exact object keys, sizes, SHA-256 hashes, typed schemas, row counts and history offset ranges.

The Iceberg table `construction_gold.metrics` lives at `s3://lakehouse-gold/construction/metrics`. A row is keyed by metric, grain, city, project ID and IST calendar month. Grain is `overall`, `city` or `project`. Calendar months run from the earliest project creation through the Silver reporting month, inclusive. The reporting month has `is_closed=false` and its sales are month-to-date. With no projects, the table contains only overall metrics and the reporting month.

| Fields | Iceberg type and interpretation |
|---|---|
| `metric`, `grain`, `city`, `project_name`, `unit`, `silver_run_id` | String |
| `project_id`, `eligible_count`, `missing_count` | Long |
| `month`, `is_closed`, `reporting_at` | Date, boolean, UTC timestamp with zone (microseconds) |
| `value`, `numerator`, `denominator` | Decimal(38,6). INR inputs are rounded per floor to paise. Percentages and days are rounded only for the published value. |

For filters, sum components from disjoint groups at the same grain and reporting period. Counts and monetary amounts use `numerator` for the known total. Suppress a monetary result if the summed missing count is positive. Progress and conversion use 100 times summed numerator divided by summed denominator. The `completed` count is the completed-unsold inventory count. Duration numerators are elapsed **seconds** and denominators are valid floor counts. Divide summed seconds by summed valid count and by 86,400. For monthly growth the components are current and previous booked INR. Apply the growth formula after filtering, only for a closed month with a positive previous total and complete coverage. A null previous amount marks the first month.

A short application-catalog write transaction serializes publishers. PyIceberg stages a full replacement of the live data files, reads back the staged snapshot and publishes one Iceberg catalog pointer. The snapshot summary stores the Silver run ID, manifest digest, reporting instant and Gold transform version. SQLite links the snapshot ID to the published Silver manifest in `cdc_runs.gold_snapshot_id`. A retry checks snapshot metadata and rows and repairs a missing link. Uncommitted files from an interruption are outside the reader's snapshot.

Run `.\.venv\Scripts\python.exe -B tests/construction/stage7.py` for the approved 57-event baseline. The optional `--publication-drill` exercises the transition between the two Stage 6 manifests before the newer one has a Gold snapshot. Acceptance compared 860 rows across 10 reporting groups and 36 IST months against an independent PostgreSQL calculation. The two snapshot IDs in publication order were `7590026436981940168` and `2761326161700259977`.

| City | Projects | Floors | Finished | Sold | Booked INR | Historical completion INR | Unsold pipeline INR | Completed-unsold INR |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Bengaluru | 2 | 6 | 4 | 3 | 32,943,549.25 | 39,329,549.25 | 32,370,000.00 | 10,686,250.00 |
| Mumbai | 2 | 6 | 4 | 3 | 27,584,416.00 | 35,314,416.00 | 15,210,000.00 | 5,021,250.00 |
| Pune | 2 | 5 | 3 | 2 | 10,660,000.00 | 15,300,000.00 | 17,160,000.00 | 5,665,000.00 |
| Overall | 6 | 17 | 11 | 8 | 71,187,965.25 | 89,943,965.25 | 64,740,000.00 | 21,372,500.00 |

Demo Gardens has zero floors, zero sales and unavailable progress and conversion. June and July 2024 booked INR 19,392,000 and 20,604,000 respectively, with July growth of 6.25%. June and August 2025 booked INR 20,357,549.25 and 10,834,416 respectively. Other months had zero sales. Growth was −100% in August 2024, July 2025 and September 2025. Construction averaged 74.727273 elapsed days across 11 finished floors, and completion-to-sale averaged 45.625000 days across eight bookings.

| Project ID | City | Floors | Finished | Sold | Booked INR | Historical completion INR | Unsold pipeline INR | Completed-unsold INR |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | Pune | 5 | 3 | 2 | 10,660,000.00 | 15,300,000.00 | 17,160,000.00 | 5,665,000.00 |
| 2 | Pune | 0 | 0 | 0 | 0.00 | 0.00 | 0.00 | 0.00 |
| 3 | Mumbai | 5 | 3 | 2 | 16,750,000.00 | 24,480,000.00 | 15,210,000.00 | 5,021,250.00 |
| 4 | Bengaluru | 5 | 3 | 2 | 12,586,000.00 | 18,972,000.00 | 32,370,000.00 | 10,686,250.00 |
| 7 | Bengaluru | 1 | 1 | 1 | 20,357,549.25 | 20,357,549.25 | 0.00 | 0.00 |
| 8 | Mumbai | 1 | 1 | 1 | 10,834,416.00 | 10,834,416.00 | 0.00 | 0.00 |

## Stage 8 · Construction intelligence dashboard

Run from the repository root in Windows PowerShell with the existing lakehouse virtual environment.

```powershell
.\.venv\Scripts\python.exe -m pip install --only-binary=:all: -r dashboard/requirements.txt
.\.venv\Scripts\python.exe -B scripts/provision_dashboard.py
.\.venv\Scripts\python.exe -B -m streamlit run dashboard/app.py
```

Open [the local dashboard](http://127.0.0.1:8501). The project Streamlit configuration binds the server to loopback, disables usage telemetry and disables automatic file watching. The Windows/Python 3.14 dashboard requirements pin Streamlit 1.59.1 and its additional dependencies against the existing lakehouse versions.

Each browser session loads the current Iceberg snapshot ID and explicitly scans that ID. The reporting cut, Silver run ID and snapshot ID are shown in the view. Filters operate on the same in-memory rows. **Refresh snapshot** reads the latest Gold publication and replaces the session view only after loading and checking it. A failed refresh keeps the previous view visible with a warning. An older reporting date is labelled in the sidebar. Pipeline publication remains a separate manual operation.

The dashboard identity has only `s3:GetObject` on the construction Gold table prefix. The publisher and provisioning credentials stay outside the dashboard runtime. The shared Iceberg SQLite catalog opens in read-only mode with initialization disabled.

Choose a city, then one or more projects. The default includes all projects. All monetary KPIs use INR with Indian digit grouping. The sales chart shows lakh INR and the monthly table gives exact rupees and paise. Progress, conversion, durations and growth recompute from disjoint project components; the table displays the published IST month and marks the open month as month-to-date. A missing eligible valuation displays as unavailable with a coverage count. Clearing all projects shows a selection prompt. A selected zero-floor project still counts as one project.

Run `.\.venv\Scripts\python.exe -B tests/construction/stage8.py` for automated acceptance against the approved two-snapshot baseline. The tests exercise the rendered metrics, chart data, filters, snapshot replacement, failed reads and scoped storage permissions. Independent visual and interactive acceptance uses the loopback URL above.

### Filtered chart redraw regression

Switching from the full portfolio to Pune updated the floor KPI from 17 to 5, but the lifecycle chart still showed 3 planned, 3 under construction, 3 completed-unsold and 8 sold. The server sent the correct Pune counts. Both Arrow payloads had the same dimensions, column names and byte length (1,128 bytes), so Streamlit 1.59.1 reused the previous Vega chart without redrawing its marks. The lifecycle, monthly sales and monthly growth chart specifications now carry the pinned snapshot ID and sorted selected project IDs. Changing either causes the browser to redraw the chart.

The same-session regression failed before the fix and passed afterward. It checks that lifecycle counts sum to the displayed floor KPI and that monthly chart values match the selection. Independent browser verification confirmed Bengaluru (1 planned, 1 under construction, 1 completed-unsold, 3 sold), Pune (1, 1, 1, 2), filtered revenue and monthly sales. Demo Gardens alone showed zero floors in all four states and unavailable progress and conversion.

## Stage 9 · Integrated validation

Nine simulator commits extended the approved cut by ten CDC records, including a cancellation tombstone. The previous two Silver runs and Gold snapshots remain queryable. When a new snapshot adds projects, an explicit dashboard refresh expands a previously complete project selection to include the additions. An explicit subset or empty selection retains its meaning. The integration test exercises all three cases with the two actual adjacent snapshots.

The [construction runbook](CONSTRUCTION_RUNBOOK.md) records the scenario, expected deltas, durable identities, verification commands and operating procedure.

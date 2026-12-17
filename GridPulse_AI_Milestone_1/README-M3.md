# GridPulse AI | Milestone 3 — End-to-end streaming pipeline

## Purpose and boundaries

M3 implements the vertical slice promised in M0: raw Kafka telemetry → Flink J01 validation/enrichment/deduplication → validated Kafka → Astra DB operational projection and independent Flink J08 → Iceberg archive → Trino canonical views. It is **not** yet M4 anomaly detection or M5 full serving API. M2 history stays local until M6.

The package is an additive overlay for your successfully tested M1+M2 project. Do not replace your working Docker Compose, RustFS/object-store configuration, Flink image, .env, or original Makefiles. The included contracts are exact copies of M0/M1/M2; compare if you edited them. New topic `energy.clock.validated.v1` uses the existing clock schema; no v1 payload changes. M3 uses the **same shaded SQL Kafka connector** as the existing M1 Flink image (1.20.2, Java 17, connector 3.3.0-1.20). It does not pull new container images for normal execution.

## 1. Install

1. Commit/backup the project and extract the ZIP to a temporary directory.
2. Merge the **contents** of `GridPulse_AI_Milestone_3/` into your existing project root (with `docker-compose.yml`, `simulator/`, `contracts/`). Do not nest the project. Add `runs/`, `flink-jobs/vertical-slice/target/` to your existing .gitignore if not already ignored.
3. Activate the same M1/M2 virtual environment.

```bash
source .venv/bin/activate
make -f Makefile.m3 test-python
docker compose ps
```

Ensure the tested Kafka, Schema Registry, Flink JM/TM, object store, Iceberg REST catalogue and Trino are running. Do not run M1 smoke while M3 jobs are active (M1 probes restart services). No new Python dependencies. The ZIP includes the compiled Java 17 JAR and its SHA-256 digest; normal submit uses that JAR if you have not built from source. To rebuild/test (JDK 17 + Maven 3.9.9 recommended):

```bash
make -f Makefile.m3 build
# OR, if you have no host Maven/JDK, build in the M1 Maven image:
make -f Makefile.m3 build-docker
```

Building may download dependencies. The Docker builder only compiles in the source folder and keeps a Maven cache volume; it does not change M1 images or volumes. A locally built target JAR takes priority over the packaged dist JAR.

## 2. Provision the additive clock topic

```bash
python -m gridpulse_m3 provision
```

Checks the existing M1 topics, creates `energy.clock.validated.v1` with six partitions if absent and registers the existing clock schema for the new subject. Default host Kafka/registry/Flink ports follow your .env; internal Kafka defaults to `kafka:29092`. Set `M3_KAFKA_INTERNAL` if your internal listener differs. Provisioning is idempotent; no deletion of topics.

## 3. Launch J08 archive (one global job, all runs)

```bash
python -m gridpulse_m3 archive
```

This creates two append-only Iceberg format-v2 tables if absent and the Trino views, and submits one checkpointed Flink SQL statement set. The raw archive consumes raw, topology/profile, clock and DLQ topics directly, independently of J01; Silver reads only validated output topics using read_committed. It archives **all retained runs**, including earlier M2 data, since Bronze is the durable raw log. Ensure disk space and avoid starting two archive jobs. State receipt: `runs/.m3/archive.json`.

The catalogue clause is read verbatim from your **working** `infrastructure/iceberg/smoke.sql`, so the RustFS/MinIO endpoint and S3 configuration you tested in M1 are preserved. If your current working M1 SQL file is located elsewhere, set `M3_CATALOG_SQL=/absolute/path/to/working-smoke.sql` (must contain `CREATE CATALOG lake WITH (...);`). The archive does not modify the working file, credentials or image. If the job is already running but installation of views failed, fix Trino and re-run just `python -m gridpulse_m3 views`; do not launch another archive. If you changed internal service names beyond the object store, see the configurable Kafka listener above; the M1 service names flink-jobmanager, flink-taskmanager, trino are assumed.

## 4. Run the main acceptance fixture (fresh isolated namespace)

Use a small separate 100-meter M2 dataset to prove validation and recovery cheaply. **Do not run the live M2 simulator on this run**: fixtures deliberately publish invalid bytes, an ID conflict and a wrong key. Keep your successfully tested M2 demo run unchanged.

```bash
python -m simulator prepare --run-dir runs/m3-acceptance \
  --namespace m3-acceptance --meters 100 --days 2 --seed 42

python -m simulator publish-reference --run-dir runs/m3-acceptance
python -m gridpulse_m3 bootstrap --run-dir runs/m3-acceptance
python -m gridpulse_m3 submit --run-dir runs/m3-acceptance
```

Expected reference readiness: 226 topology records and 4,896 profiles. Bootstrap verifies all received reference keys and content against the M2 manifest/checksums, validates all reference schemas and hierarchy, and writes `runs/m3-acceptance/m3/reference-snapshot.json`. J01 is not submitted before this succeeds. The initial topology is frozen within a run; M4 will consume profile versions. A new run needs a new bootstrap, J01 job, consumer group and transaction ID prefix.

Start the Astra writer in **another terminal** with the same venv and project root, only if you approve sandbox writes and have configured the M1 Astra endpoint, scoped application token, keyspace and quota:

```bash
ASTRA_M3_ALLOW_WRITES=yes python -m gridpulse_m3 writer \
  --run-dir runs/m3-acceptance --max-rows 1000
```

This creates (if absent) and seeds the M0 `asset_metadata` table and creates `meter_state_versions`, checks a reference row, then consumes only validated meter readings. Reads/writes are limited to selected run ID. Do not use a production database. No consumption profiles or history are written to Astra by M3. Leave the writer running through the recovery test; Ctrl+C to stop. Without Astra, run verify with `--skip-astra` (partial acceptance only).

Back in the first terminal:

```bash
python -m gridpulse_m3 fixture --run-dir runs/m3-acceptance --phase first
python -m gridpulse_m3 verify --run-dir runs/m3-acceptance
```

Expected `PASS T03 T04 T05`, `PASS T17`, `PASS T14`. Overall is PARTIAL until T26 is completed. Fixture publication waits for a committed primary clock and r1 before sending r2; this tests late/corrected input rather than merely relying on separate-topic ACKs.

## 5. Prove checkpoint recovery (initial T26)

This deliberately restarts **only your M1 Flink TaskManager**; it does not restart Kafka, RustFS or Astra. Run only in a dedicated demo environment where you accept the momentary interruption. The script refuses if any other active Flink job exists. It requires both J01 and J08 to have completed external checkpoints, restarts TaskManager, then observes checkpoint restoration and both jobs RUNNING.

```bash
python -m gridpulse_m3 restart-taskmanager --run-dir runs/m3-acceptance
python -m gridpulse_m3 fixture --run-dir runs/m3-acceptance --phase after
python -m gridpulse_m3 verify --run-dir runs/m3-acceptance
```

After restart the fixture replays the exact original r1 payload and sends a new reading. Expected: original r1 remains one validated output, r2 remains the latest revision, and the fresh reading appears. Bronze preserves all raw source positions. T26 combines actual Flink restore evidence and post-restore Kafka/lakehouse assertions; an external checkpoint existing alone is not a PASS.

Final evidence is `runs/m3-acceptance/m3/acceptance-after.json`. **Only status PASS** with T03/T04/T05/T14/T17/T26 indicates the intended M3 gate has passed on your infrastructure. M5/M6/M9 extend T14/T17/T26 coverage.

The fixture purposely uses a fixed simulated start from M2, not wall time. Before restore: 2 meter revisions, 1 feeder, 1 device event, 3 explicit clock ticks (one final tick for a quiet meter), and 7 DLQ messages; after restore: 3 meter revisions, remaining counts unchanged. Malformed raw bytes are preserved losslessly in Bronze and in base64 DLQ. No outage or fraud decisions are made in M3.

## 6. Process the full M2 business demonstration

Once acceptance passes, use your existing M2 run that obtained PASS T02 **if its raw/reference events are still retained in Kafka and no prior J01 has processed this run**. Substitute the actual run directory (e.g. `runs/demo-m2`):

```bash
python -m gridpulse_m3 bootstrap --run-dir runs/demo-m2
python -m gridpulse_m3 submit --run-dir runs/demo-m2
# In another terminal, explicit sandbox opt-in (9,000-ish readings in the bounded canonical demo)
ASTRA_M3_ALLOW_WRITES=yes python -m gridpulse_m3 writer \
  --run-dir runs/demo-m2 --max-rows 20000
```

The archive job is already running and automatically ingests all output topics. It does not need restarting. J01 starts from earliest retained raw Kafka offsets and filters to this run, so historical raw M2 records can be processed without replaying the simulator. Stop the acceptance J01 first if resources are limited (see lifecycle). For a new live demonstration use a new run directory + namespace, seed references and bootstrap **before** starting the clock, then run M2 with `--no-reference`:

```bash
python -m simulator prepare --run-dir runs/demo-m3 --namespace demo-m3
python -m simulator publish-reference --run-dir runs/demo-m3
python -m gridpulse_m3 bootstrap --run-dir runs/demo-m3
python -m gridpulse_m3 submit --run-dir runs/demo-m3
# start Astra writer in a second terminal for runs/demo-m3 if approved
python -m simulator run --run-dir runs/demo-m3 --no-reference \
  --speed 180 --intervals 9 --plan scenarios/canonical-demo.json
```

The M2 no-reference option is safe here because M3 bootstrap proved the complete retained reference set. 180x is a target speed, not a throughput SLA. Kafka writes, checkpoint commits and Astra writes have different latency; expect eventual consistency, not distributed atomicity.

## 7. Examine the data

Kafka UI: open your existing M1 Kafka UI, filter using the run ID from the corresponding manifest. Inspect:
- `energy.meter.readings.validated.v1` enriched city, feeder, transformer, customer type, topology version, source_event_id.
- `energy.feeder.readings.validated.v1`, `energy.meter.events.validated.v1`.
- `energy.clock.validated.v1` monotonic explicit per-meter progress (clock ticks are not meter readings).
- `energy.deadletter.v1` reason and original source topic/partition/offset/base64.

Trino CLI:

```sql
SELECT run_id, meter_id, interval_end, revision, import_kwh, feeder_id
FROM iceberg.silver.meter_readings_canonical
WHERE run_id = '<RUN_UUID>' AND meter_id = 'MTR-00001';

SELECT source_topic, source_partition, source_offset, parse_status, to_hex(raw_payload)
FROM iceberg.bronze.raw_events_canonical
WHERE run_id = '<RUN_UUID>'
  AND source_topic = 'energy.meter.readings.raw.v1';
```

For the business run query MTR-00142 instead. Use bounded run/day filters. `lakehouse/m3/views.sql` defines the canonical views. Astra exact partition query (shown in JSON for the Data API table endpoint `meter_state_versions`):

```json
{"find":{"filter":{"run_id":"<RUN_UUID>","meter_id":"MTR-00001","day":"2026-12-16"},"sort":{"interval_end":-1,"revision":-1},"options":{"limit":1}}}
```

The same validated event_id is used in Kafka, Astra and Iceberg. Latest revision is sorted by interval end then revision, so a delayed old revision cannot replace a newer row.

## 8. Status, lifecycle and troubleshooting

```bash
python -m gridpulse_m3 status --run-dir runs/m3-acceptance
python -m gridpulse_m3 cancel --run-dir runs/m3-acceptance --job j01
# Only if done with the shared archive; stop writers separately with Ctrl+C.
python -m gridpulse_m3 cancel --run-dir runs/m3-acceptance --job archive
```

Cancel requires a completed external checkpoint and prints the path. It does not delete data or offsets. In-flight uncheckpointed records may be replayed from the checkpoint. For manual restore use `submit --run-dir ... --deployment demo --restore s3://.../chk-N` with original deployment ID and snapshot; `archive --restore s3://.../chk-N` with original archive SQL/plan. Manual restore is intentionally guarded; the acceptance test specifically proves automatic TaskManager restore, not arbitrary JobManager restart/SQL plan migration. If a submit fails after partial launch, inspect the Flink UI before retrying; never blindly start another job for the same run. A fresh namespace avoids mixing business output. Do not delete receipt files to force a replay. If you change M1 configuration or Flink versions, rebuild against your actual connector and run tests.

If reference bootstrap fails, check T02 retention, correct run directory and exact reference values. For a fresh run publish its references once; never overwrite an old namespace with new values. If SQL submission fails, inspect JM logs and the copied SQL script locally (contains the same catalogue settings as M1; don't share secrets). If writers stop on quota/network errors, fix the issue and restart using the same run/group; offsets were not advanced past the failed batch. Immutable PK writes are replay-safe, and the writer never advances offsets on partial or ambiguous insert results. Writer budget is per invocation. Avoid running more than one writer for the selected run.

See `docs/milestone-3.md` for exact design, limitations and evidence. Proceed to M4 after the real local acceptance gate passes. 

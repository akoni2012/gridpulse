# GridPulse AI | Milestone 2 — Energy data simulator

**Status:** simulator implemented; offline tests and full-size reproducibility passed. Live Kafka integration (T02) is ready for validation against your tested Milestone 1 environment. Optional Astra reference seeding is supplied but has not been tested against your cloud account.

## 1. Install without changing Milestone 1

1. Back up or commit your existing GridPulse AI repository.
2. Unzip `GridPulse_AI_Milestone_2.zip` to a temporary directory. Merge the **contents** of the enclosed `GridPulse_AI_Milestone_2/` folder into the existing Milestone 1 project root (the folder containing `docker-compose.yml`, `.env` and `Makefile`). Do not create a nested project.
3. Keep your existing Compose file, RustFS/object-store configuration, Flink images and all other infrastructure changes. This overlay contains no replacement infrastructure, .env or original Makefile. Its supplied `contracts/` files are byte-identical to the original M1 contracts; if you modified a contract locally, compare before merging and run the tests.
4. From the project root in VS Code, activate the M1 Python environment:

   ```bash
   source .venv/bin/activate
   python --version
   # Only if dependencies are missing:
   python -m pip install -r requirements-m1.txt
   # Ignore generated datasets in version control (add runs/ to .gitignore):
   make -f Makefile.m2 test
   ```

   Alternatively use the exact Python commands below. No new dependencies beyond M1's jsonschema, confluent-kafka and python-dotenv. No Docker service, LLM, Spark or Astra credentials are needed for offline simulation. Tested with Python 3.12 in the authoring environment.

## 2. Generate 30 days of data and run T01

```bash
python -m simulator prepare --run-dir runs/demo-m2 --namespace demo-m2 \
  --meters 1000 --days 30 --seed 42 --start 2026-12-16T10:00:00Z

python -m simulator verify --run-dir runs/demo-m2
```

This generates a synthetic network: 2 cities → 4 substations → 20 feeders → 100 transformers → 1,000 meters (residential, commercial, industrial). Every feeder has 50 meters; each transformer has 10. Each transformer has a simulated gateway identifier.

Historical baseline contains 1,440,000 meter interval readings, 28,800 feeder readings, 144,000 transformer readings, 96,192 meter/city time-of-day/day-type profiles and a complete topology. Each interval reconciles against 6% illustrative technical losses. The history has a separate run ID and contains no injected anomalies. All history is stored locally (gzip JSON Lines); do **not** send all history into the live Kafka stream. Milestone 6 loads it into Iceberg. The initial profiles are derived now so Milestone 3 can already use them.

Expected output: `PASS T01`. Default validation samples history/profile schemas and validates every topology and all interval balances/counts; use `--full-schema` on verify to validate every generated row against JSON Schema, which takes longer. The supplied evidence contains the full default 30-day run, and a second identical generation (including hashes). Use the same configuration and namespace in a different directory to reproduce the files offline.

Disk: allow at least 300 MB free for one default dry-run plus seed files, preferably 1 GB or more for repeated tests. The tested seed occupies ~103 MB; the default 9-interval JSONL rehearsal is another ~175 MB. Actual disk use varies. Keep an eye on Docker disk space separately; no volumes need to be deleted.

## 3. Run the live demonstration against Kafka (T02)

Make sure your working M1 Kafka is up (start it using your existing M1 procedures). Verify with `docker compose ps`. No other business pipeline needs to run yet.

```bash
python -m simulator run --run-dir runs/demo-m2 \
  --speed 180 --intervals 9 --plan scenarios/canonical-demo.json

python -m simulator verify-kafka --run-dir runs/demo-m2
```

The producer loads the existing .env and defaults to localhost:9092 (or KAFKA_HOST_PORT). Use `--bootstrap localhost:YOUR_PORT` for a different listener. It checks all seven topics before publishing; it will not create missing topics. Uses the existing M0/M1 JSON contracts and emits plain UTF-8 JSON, not schema-registry-framed bytes. Its local schema validator rejects invalid records before sending.

The reference bootstrap publishes topology and consumption profiles first; then the measurement clock starts. At speed 180, one simulated 30-minute interval targets ten wall seconds (nine intervals ~90 seconds **after** the reference bootstrap). The producer waits for acknowledgements at minute boundaries; slow brokers/validation may lengthen the run. It does not skip time to catch up. A bounded run produces the closing interval and final tick.

In Kafka UI (if enabled by M1, default localhost:8080) inspect the seven topics below, filtering by the run ID from `runs/demo-m2/manifest.json`. The messages are **raw observations**, not yet anomalies/incidents; detection is a later milestone.

`verify-kafka` is read-only from the start of retained partitions through a snapshot of their end offsets. It checks schema, topic/key, count, and same-ID identical payloads; it filters by the run ID and never commits offsets or resets another consumer group. Expect `PASS T02` and `runs/demo-m2/T02-kafka.json`. Run promptly before log retention/compaction changes the sample; if needed add `--timeout 600`. Run on a fresh namespace each time; an old/prior run or repeated live publication can produce count mismatches. The audit is designed for the bounded 1k run, not a huge continuous stream.

## 4. What the canonical script demonstrates

All times are **simulated UTC**, starting at 10:00 on 16 December 2026. They are fixed for reproducibility; not real current conditions.

| Injection time | Source behaviour / expected observation |
|---|---|
| 10:00 | MTR-00142 uses 8.7 kWh in 10:00–10:30 interval. Historical weekday slot mean 1.12 kWh, p95 1.50, standard deviation .21. |
| 10:30 | FDR-012: 500 kWh supplied / 420 measured at 11:00; gross discrepancy 80 kWh (16%), expected 30 kWh (6%), residual 50 kWh (10%), 100% coverage. |
| 11:00 | 50 meters connected to FDR-008 emit POWER_LOSS; 46 restored at 11:02 and remaining 4 at 11:04. |
| 11:30 | MTR-00218 misses one scheduled reading at 12:00 with no POWER_LOSS. Meter sends next scheduled reading. |
| 12:00 | MTR-00142 interval ends at 12:30 but reading is sent at simulated 12:38, preserving original event time. |
| 12:30 | At 13:00, one MTR-00142 reading is sent twice with identical ID, revision and payload. |
| 13:00 | CITY-B demand rises from the historical 1,000 kW baseline to 1,350 kW equivalent average demand in the interval. |
| 13:30 | MTR-00142 reading initially reports half actual energy at 14:00 (r1); corrected r2 arrives at 14:08 with same logical interval and a different ID. |
| 14:30 | Final interval (14:00–14:30) and final clock tick; run COMPLETE. |

A local ground-truth file contains expected scenario values and source event IDs. It is strictly for testing; not a Kafka topic or feature for downstream models.

## 5. Interactive live scenario controls

For a new run, use a new directory **and namespace**. You can generate shorter history for quick experiments, though the exact canonical profiles require 30 days.

Terminal 1:

```bash
python -m simulator prepare --run-dir runs/interactive-01 \
  --namespace interactive-01 --meters 1000 --days 30 --seed 42
python -m simulator run --run-dir runs/interactive-01 --speed 180
```

Terminal 2 (after status says RUNNING):

```bash
python -m simulator status --run-dir runs/interactive-01
python -m simulator inject --run-dir runs/interactive-01 consumption_spike --target MTR-00142 --value 8.7
python -m simulator inject --run-dir runs/interactive-01 feeder_loss --target FDR-012 --value 16
python -m simulator inject --run-dir runs/interactive-01 feeder_outage --target FDR-008
python -m simulator inject --run-dir runs/interactive-01 power_restoration --target FDR-008 --count 46
python -m simulator inject --run-dir runs/interactive-01 power_restoration --target FDR-008
```

Other available injections (same command prefix):

| Scenario | Arguments |
|---|---|
| meter_offline | --target MTR-00218 --duration-intervals 1 |
| gateway_failure | --target GW-001 --duration-intervals 2 |
| meter_tamper | --target MTR-00142 --value 85 (percent under-reporting) |
| demand_surge | --target CITY-B --value 35 (percent above baseline) |
| transformer_overload | --target TR-045 --value 120 (percent rated kVA) |
| low_voltage | --target MTR-00218 --value 190 (volts) |
| late_reading | --target MTR-00142 --delay-minutes 8 |
| duplicate_event | --target MTR-00142 |
| correction | --target MTR-00142 --delay-minutes 8 |

Injections enter an atomic local filesystem command queue and are applied on the next simulated minute. Interval scenarios affect the next completed 30-minute interval; a spike partway through an interval specifies the interval reading, not instantaneous power. Power events are asynchronous. Wait for a scenario to complete before injecting a conflicting scenario on the same asset (overlapping overrides are not a validated demo mode).

Use `inject ... pause`, `inject ... resume` and `inject ... stop` without a target. While paused, simulated time stops. Ctrl+C stops gracefully and flushes already-emitted records. A stopped or failed run can be incomplete, including pending delayed events; no checkpoint/resume of simulator state. Use a fresh namespace/directory for a new run. A completed run directory cannot be reused by the same simulator.

## 6. Offline rehearsal (no Kafka needed)

Use a separate namespace/directory to avoid reuse of the live run:

```bash
python -m simulator prepare --run-dir runs/rehearsal --namespace rehearsal
python -m simulator verify --run-dir runs/rehearsal
python -m simulator run --run-dir runs/rehearsal --dry-run --unpaced \
  --intervals 9 --plan scenarios/canonical-demo.json
python tests/check_m2_canonical.py runs/rehearsal
```

The offline output is `live-events.jsonl` (each line has topic, key, value). All emitted records are schema-validated, with deterministic simulated ingestion timestamps; the live Kafka mode instead uses genuine wall-clock emission timestamps. The checker asserts exact counts and business fixtures against actual emitted records. This is a producer-side proof, not evidence that Kafka or Flink delivered or processed them.

## 7. Optional Astra DB reference data

Astra is the low-latency context/operational serving layer, not the raw historical storage layer. M2 provides an optional Data API reference projection of the synthetic asset metadata and topology relationships. By default no cloud writes happen. M3/M5 will implement Flink-derived readings and other serving tables. M8 will ingest incident knowledge separately.

If you want a sandbox reference preview, review your M1 `.env` and confirm database endpoint, scoped token, keyspace and quota. Then:

```bash
ASTRA_M2_ALLOW_WRITES=yes python -m simulator seed-astra --run-dir runs/demo-m2
```

Creates the three M0 tables if absent and inserts exact run-scoped primary keys: `asset_metadata` (1,126), `assets_by_parent` (1,124), `meters_by_feeder` (1,000). Reads back one known city. To additionally seed 96,192 profile rows, add `--include-profiles` **only after reviewing cost/quota**. Batch size 50; sequential requests; failures stop rather than retry indefinitely. Existing table definitions must match the M0 schema. This opt-in script has unit-tested projections but has not been run on an actual Astra database in the authoring environment. Do not run it against production; no deletion/reset or token logging.

## 8. Scale configuration

The normal demo is 1,000 meters. For the business-scale topology and a controlled load experiment:

```bash
python -m simulator prepare --run-dir runs/scale-01 \
  --namespace scale-01 --meters 100000 --days 0
python -m simulator run --run-dir runs/scale-01 --speed 1 \
  --clock-mode global --max-rate 1000 --intervals 1
```

This uses no historical baseline and no canonical scenario plan; it emits topology plus one interval of measurements, throttled at a target cap of 1,000 events/s. It can take a long time at speed 1 (30 simulated minutes = 30 wall minutes). Change speed if desired but keep the explicit cap. Global clock is for producer-only scale testing, not equivalent to the meter-keyed clock contract required by Flink M3. A 100k topology passed the unit verification; no throughput/latency benchmark of a 100k live stream was performed. 30 days at 100k meters would be 144 million meter records and requires explicit `--allow-large-history`, considerable disk/memory, and is intentionally excluded from this demo.

## 9. Outputs and troubleshooting

- `manifest.json`: configuration, counts and SHA-256 digests; `reference/`: topology, entity JSON files, profiles, customer load parameters, illustrative synthetic past incidents.
- `history/`: topology and three gzip JSONL measurement files.
- `status.json`, `run-summary.json`: progress and acknowledged/recorded counts, including outstanding delayed events; `control/`: applied and queued commands; `ground_truth/incident_expectations.jsonl`: truth for assertions.
- `make -f Makefile.m2 prepare|verify|canonical|live|audit|status|test|astra` are optional convenience targets. Defaults: RUN=runs/demo-m2, NAMESPACE=demo-m2, METERS=1000, DAYS=30, SEED=42, START fixed, SPEED=180; override variables on command line.
- Connection error: check `docker compose ps`, advertised host listener and Kafka port; use your functioning M1 setup (no Compose rebuild required). Missing topics: run the existing M1 provisioning process. 
- Package import error: use project root and the same .venv as M1. Existing run directory: choose a fresh directory and namespace, never silently overwrite prior evidence. If long command appears slow, check status and broker logs; reference loading can take time before the simulated clock starts.
- For more details: `docs/milestone-2.md`; recorded offline proof in `evidence/`.

Proceed to Milestone 3 when your real Kafka run and T02 audit pass. No detector, Flink business logic, live serving writer, lakehouse ingestion, dashboard or AI assistant has been implemented in this milestone.

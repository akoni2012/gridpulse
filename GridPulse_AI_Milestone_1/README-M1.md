# GridPulse AI | Milestone 1 — Infrastructure foundation

**Status:** implementation package prepared; runtime acceptance pending. Designed for the existing Milestone 0 repository. No changes to the original business requirements or JSON Schema contracts. No services or cloud data were created during authoring.

## Quick start from VS Code (Mac/Linux)

1. Commit or back up your existing repository. Unzip this package to a temporary directory and merge the **contents** of `GridPulse_AI_Milestone_1/` into the project root (where your `docs/` folder lives). Keep your existing PRD, ADRs and design files. The 17 schemas and 17 fixture JSON files are exact copies from M0; compare if you edited them. Merge existing `.gitignore`, `.env.example`, Makefile and other same-name configuration rather than overwriting changes. This package does not contain a real credential file.
2. Open the VS Code integrated terminal at the project root. Install Docker Desktop **or** Colima with Docker CLI + Compose v2, Python 3.10–3.12 and Make. Pick one Docker engine/context.
3. Check resources first: `df -h /System/Volumes/Data` (macOS), `docker context show`, `docker info`. Aim for at least 12–16 GB RAM available to Docker and 50 GB free disk, preferably 24–32 GB Docker RAM/100 GB free disk for future milestones. Your prior Colima disk-full issue makes this important. If using Colima, an example on a machine with adequate free resources is `colima start --cpu 8 --memory 16 --disk 100`. Do not delete your existing Docker volumes to free space without review.
4. Run:
   ```bash
   make setup
   make preflight
   make start-core
   make start
   make start-ui          # optional
   make ps
   make smoke             # local probes; restarts dedicated demo services
   ```
   First pull/build may take several minutes and needs Docker Hub, Maven Central and PyPI network access. The Docker build compiles the Java probe and fetches pinned connector JARs; no host Maven/JDK needed. Do not run smoke while other GridPulse jobs are active.
5. In the Astra Portal create or choose your own **Serverless (vector)** sandbox and the `gridpulse` keyspace. Copy its HTTPS API endpoint and database-scoped token into the local `.env`. Ensure the token permits table DDL and read/write in that sandbox only. Check quota/budget. Set `ASTRA_SMOKE_ALLOW_WRITES=yes`. Do not paste your token into chat or commit it.
   ```bash
   make smoke-astra
   make versions
   # Full acceptance run, including another local smoke and an isolated Astra partition:
   make verify
   ```
   The Astra probe creates only `m1_smoke_versions` if absent, inserts 25 versions in a unique run partition and repeats two keys; it does not create or delete a database. No LLM account required yet. No cloud writes happen until explicitly opted in.
6. Read `evidence/runtime/T30.json`. Only **PASS** means the M1 runtime gate is met. The per-step JSON evidence includes job/checkpoint IDs, committed messages, table names and image digests. `make stop` stops the local stack, **preserving named volumes**. No reset/drop/purge command is provided.

## Object storage update

The original MinIO Docker Hub and Quay pull paths are no longer usable anonymously. The replacement uses RustFS and AWS CLI to initialise the same two S3 buckets. For backwards compatibility the Compose services are still named `minio` and `minio-init`, the endpoint remains `http://minio:9000`, and `MINIO_*` host port overrides remain unchanged. The new named volume is `rustfs-data`; existing MinIO data is not imported or deleted. Do not switch a previously populated Iceberg catalogue or checkpoint store to an empty volume without migrating its objects. This patch is intended for a first-start M1 failure.

## Endpoints after start

| Component | Host | Container network |
|---|---|---|
| Kafka | localhost:9092 | kafka:29092 |
| Schema Registry | http://localhost:8081 | schema-registry:8081 |
| Flink | http://localhost:8082 | flink-jobmanager:8081 |
| Kafka UI (optional) | http://localhost:8080 | kafka-ui:8080 |
| RustFS API | http://localhost:9000 | minio:9000 |
| RustFS console | http://localhost:9001 | minio:9001 |
| Iceberg REST | http://localhost:8181/v1/config | iceberg-rest:8181 |
| Trino | http://localhost:8083 | trino:8080 |
| Astra | your HTTPS API endpoint | external managed database |

Change a host port in `.env` if occupied, not the internal service port; Kafka's advertised host listener follows `KAFKA_HOST_PORT`. The local RustFS login is `gridpulse-local` / `gridpulse-local-secret`. Values deliberately local-only and fixed consistently in Compose/Flink/Trino/SQL. All published interfaces bind loopback. This is not hardened infrastructure.

## What the smoke tests prove when executed

- Contract/producer: all 17 M0 contracts checked; 18 business topics with agreed partitions, cleanup policies and 7-day retention; 18 Registry subjects (feeder raw/validated share one schema); three separate one-partition smoke topics, 24-hour retention.
- Java Flink: Kafka raw smoke topic → Java filter → transactional Kafka sink; verify read_committed output and durable S3 checkpoint in RustFS; restart TaskManager and verify restored checkpoint, second unique record; restart broker and verify committed records persist.
- Lakehouse: Kafka → Flink SQL continuous append to an isolated Iceberg table via persistent REST catalogue and RustFS; read the exact row using Trino; verify S3 checkpoint; cancel job; recreate RustFS/catalogue and restart Trino; query the row again.
- Astra DB: real Data API POSTs, table creation if needed, identical PK retry, older revision after current, sorted latest and clustering range, paginated retrieval; no reliance on CAS.
- Version evidence: candidate versions in `infrastructure/versions.json`; actual pulled image IDs/digests and JAR SHA-256 values recorded by `make versions`. A tag is not an immutable digest lock; record results and pin digest overrides before relying on them for reproducibility.

## Further reading

- `docs/milestone-1.md`: implementation status, design choices, troubleshooting, acceptance criteria and references.
- `evidence/authoring-validation.txt`: executed static and mocked tests; not runtime evidence.
- `tests/test_m1_static.py`: unit tests runnable with `.venv/bin/python tests/test_m1_static.py`.
- `infrastructure/kafka/topics.json`: authoritative topic provisioning manifest.
- `infrastructure/iceberg/smoke.sql`: Flink SQL streaming smoke template.
- `flink-jobs/infra-smoke/`: Java smoke job (not J01 business pipeline).

Milestone 2 starts after T30 passes locally. No simulator, business processing job, production Astra schema, serving API, dashboard, Langflow or model is deployed in M1.

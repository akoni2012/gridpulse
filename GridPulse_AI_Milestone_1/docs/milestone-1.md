# Milestone 1 delivery and validation runbook

Date: 16 December 2026. Status: implementation delivered; integration test gate open.

## Scope against M0
| Work item | Delivered | Remaining evidence |
|---|---|---|
| I01 candidate version baseline | versions.json, pinned Docker tags, Maven POM and connector versions | Pull/build on target platform, record image digests, verify no incompatible JARs; actual Java compilation |
| I02 Kafka + registry | Kafka KRaft single broker, topic manifest, 18 subjects, plain JSON validation and smoke producer | Confirm provisioning, producer/consumer and schema rejection |
| I03 Flink/checkpoints | Java transactional probe, S3 plugin + dedicated RustFS state bucket | Verify completion, checkpoint restoration after TaskManager restart, no duplicates |
| I04 object store/catalogue/Trino | persistent buckets/catalogue volume, REST fixture and Trino SQL, SQL streaming insert | Verify row and catalogue persistence after recreation |
| I05 Astra | direct HTTPS Data API smoke (no SDK dependency), dedicated test table | Run real cloud request with user's scoped token and confirm queries/retries |
| I06 operational setup | Make targets, preflight, health, evidence, error handling, local unit tests | Run T30 end to end on target machine |

M0's proposed astrapy writer remains planned for M3/M5. This M1 probe deliberately uses the v1 HTTP Data API to isolate connectivity and API semantics from SDK versions. A single-node SQLite-backed Iceberg REST **test fixture** is appropriate for the demo only; it is not a production deployment. S3 bucket `flink-state` is separate from `warehouse`. No use of Spark or Debezium. Version set is a reproducible starting candidate, not a statement that these are the newest or security-hardened versions. Verify supported image architectures and update compatible sets together.

## Deployment and persistence

```mermaid
flowchart TD
  H[Local Python smoke tools] --> K[Kafka KRaft]
  H --> R[Schema Registry]
  K --> J[Java Flink transaction job]
  J --> K
  K --> F[Flink SQL archive probe]
  F --> I[Iceberg REST fixture]
  I --> C[(SQLite catalog volume)]
  F --> M[(RustFS warehouse)]
  I --> M
  J --> S[(RustFS Flink state)]
  F --> S
  T[Trino] --> I
  T --> M
  H --> A[Astra DB Serverless HTTPS]
```

Volumes: Kafka logs and metadata, RustFS buckets, SQLite catalogue DB. Flink checkpoints retained in object storage; on cancellation they accumulate. M1 deliberately does not include JobManager HA, automatic whole-stack job resubmission, real meter topology, data seeding or persistent application services. Flink managed-state recovery is tested at TaskManager level. Kafka one-broker replication 1 is demo-only. Schema Registry stores its schema history in Kafka's internal topic. Kafka UI is optional. Compose profile `streaming` uses the lakehouse profile for RustFS state.

Registry subjects use JSON Schema draft 2020-12; plain JSON values, no Confluent wire-format magic byte or schema ID. Schema Registry is a contract catalogue, not a broker-side validation interceptor; the producer and future Flink validator must enforce schemas. Business topic keys from M0 will be implemented in M2. Smoke topics have no business schema and accept isolated test strings. The contract smoke publishes a schema-validated plain JSON fixture to an isolated input topic, not the business topics. Compacted reference topics are configured with M0 keying implied; no live schema evolution until contracts coordinated.

The RustFS service retains the legacy `minio` service name and hostname. `minio-init` now uses AWS CLI with an explicit local S3 endpoint, creates the two buckets idempotently, and exits successfully. RustFS uses a new named volume; existing MinIO files must not be mounted into it.

## Runtime acceptance

`make verify` writes PASS only after preflight, provision, all local probes, a real Astra probe and version evidence. If a step fails, inspect the terminal error and the corresponding evidence files. The wrapper writes FAIL if an exception occurs; a previously run step's evidence is not proof that a later failed run passed. Check timestamps. Stop any abandoned job via the Flink UI or `docker compose --profile streaming --profile lakehouse exec flink-jobmanager flink cancel JOB_ID`. No cloud tokens recorded in evidence.

| Test | Pass condition | Runtime result at handoff |
|---|---|---|
| T30-A | Valid Compose config and host resource report | Pending |
| T30-B | 21 topic configs verified + 18 actual registry subject definitions | Pending |
| T30-C | Valid fixture round-trip and invalid fixture rejected before publishing | Pending |
| T30-D | Exactly two run-scoped read_committed messages after TaskManager checkpoint recovery; Kafka restart retains | Pending |
| T30-E | Flink streaming Iceberg row visible through Trino, survives RustFS/catalogue recreation and Trino restart | Pending |
| T30-F | Astra 25 distinct revisions, latest 25 after stale retry, range [25,24,23], page traversal | Pending |
| T30-G | Image IDs/digests and connector hashes captured | Pending |

Static tests executed against local design and code; mocked Astra responses are not a live integration. Docker, Maven, Astra credentials were not available in authoring environment. The exact dependency set is a candidate and may need adjustment if your runtime tests reveal incompatibilities. Do not update M0 acceptance matrix T30 to PASS until actual run.

## Common troubleshooting
| Symptom | Action |
|---|---|
| Docker socket error (Colima) | `colima status`, `docker context ls`, `colima start`; check disk and VM resource limits. Don't remove VM without backup. |
| Port already allocated | Change host port in .env; restart that service and retest. Internal addresses unchanged. |
| Image lacks ARM64 | Inspect image manifest; prefer ARM64 compatible tag, or explicitly use amd64 emulation for that service after measuring resource impact. Do not force all services to amd64. |
| Maven/JAR build fails | Read build error; confirm image and artifact availability and exact Flink connector compatibility; edit version baseline, POM and Dockerfile consistently. |
| Kafka broker fails | Inspect logs; verify internal listener, host listener, KRaft cluster ID and persistent volume permission; preserve existing volumes. |
| Registry registration rejects schema | Verify installed Confluent version supports draft 2020-12; inspect compatibility and prior registered subject. Do not weaken schema silently. |
| Flink no TaskManager | Inspect JM/TM logs, slot count, memory; check S3 plugin and RustFS bucket initialization. |
| Checkpoint path missing | Check Flink UI checkpoints and RustFS flink-state bucket; inspect S3 endpoint/credentials/path-style flag. |
| Iceberg rest startup error | Inspect REST fixture logs, SQLite mount access and S3FileIO; verify catalog URI persists and catalog API /v1/config responds. |
| Trino error / S3 access | Inspect Trino logs and version-specific native S3 config; ensure same REST URI and object storage endpoint as Flink. |
| Astra HTTP 401/403 | Verify endpoint, token scope and active keyspace; never share token. |
| Astra pagination or sorting fails | Capture redacted response and check API documentation version; don't mark M1 complete. |
| Low disk | Stop stack; inspect `docker system df -v`. Avoid volume pruning without identifying data; smoke test tables/checkpoints can accumulate. |

Inspect `make logs` and `make ps`; a stopped `minio-init` with exit 0 is expected. A failed or aborted smoke run may retain checkpoint, test messages or an Iceberg table; this is intentional audit/debug evidence. Cleanup only demo-owned `iceberg.m1_smoke.events_*` tables and individual Astra smoke partitions after review (never indiscriminately delete cloud data). A user-created `m1_smoke_versions` table must not be reused if its schema differs. No cleanup is automatic.

## Sources (versioned where available)
- Kafka 3.9.1 images: https://kafka.apache.org/39/getting-started/docker/
- Flink 1.20 Kafka: https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/
- Flink 1.20 checkpoint config: https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/config/
- Flink S3 plugin: https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/filesystems/s3/
- Apache Iceberg 1.9.2 Flink: https://iceberg.apache.org/docs/1.9.2/flink/
- Iceberg REST fixture: https://hub.docker.com/r/apache/iceberg-rest-fixture/tags
- Trino 476 S3: https://trinodb.github.io/docs.trino.io/476/object-storage/file-system-s3.html
- Confluent Registry REST API 7.9: https://docs.confluent.io/platform/7.9/schema-registry/develop/api.html
- Astra Data API create table: https://docs.datastax.com/en/astra-db-serverless/api-reference/table-methods/create-table.html
- Astra Data API find rows: https://docs.datastax.com/en/astra-db-serverless/api-reference/row-methods/find-many.html
- Astra Data API insert rows: https://docs.datastax.com/en/astra-db-serverless/api-reference/row-methods/insert-many.html

- RustFS Docker deployment: https://docs.rustfs.com/en/installation/container/docker
- RustFS S3 API: https://docs.rustfs.com/en/administration/protocols/s3
- Iceberg object store migration: https://github.com/apache/iceberg/issues/18246

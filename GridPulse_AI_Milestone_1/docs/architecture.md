# Solution architecture

Version 1.0 | Design baseline | 16 December 2026

## 1. Logical architecture
```mermaid
flowchart TD
  S[Python simulator / scenario control] --> K[Kafka raw and reference topics]
  K --> V[Flink validation and topology enrichment]
  V --> C[Kafka validated topics]
  C --> A[Flink consumption and demand analytics]
  C --> B[Flink feeder reconciliation]
  C --> O[Flink outage and fleet health]
  A --> R[Kafka metrics and anomaly topics]
  B --> R
  O --> R
  R --> I[Flink incident correlation]
  I --> E[Kafka incident revisions]
  K --> L[Flink archive job]
  C --> L
  R --> L
  E --> L
  L --> H[Iceberg REST catalogue + MinIO]
  C --> W[Python Astra writer]
  R --> W
  E --> W
  W --> D[Astra DB Serverless Data API]
  H --> T[Trino]
  T --> P[Python historical profile publisher]
  P --> K
  K --> W
  D --> F[FastAPI]
  T --> F
  F --> U[Streamlit dashboard]
  F --> G[Langflow copilot]
  G --> U
  N[Engineering knowledge ingestion] --> D
```
The diagram depicts logical flows, not a deployed topology. Kafka is the event log, Flink is the computation engine, Astra DB is the operational/AI serving store, Iceberg is the historical record, Trino is the SQL interface. No cross-system atomic transaction is assumed.

## 2. Five streamhouse responsibilities
| Responsibility | Input → output | Failure detection / response | Owner (role) |
|---|---|---|---|
| Capture | Simulator telemetry and seeded topology → schema-versioned Kafka records | Producer delivery callbacks; retries with same event ID; stop scenario on unrecoverable error | Simulator developer |
| Transport | Raw/refined/derived events → independent consumers | Broker/consumer lag, retained offsets, failed transactions | Platform engineer |
| Transform | Kafka events and references → validated data, metrics, anomalies, incidents | Flink job health, watermark lag, checkpoint failures, DLQ and late-event counts | Streaming developer |
| Govern | Contracts, data quality, provenance, access rules → trusted datasets | Schema rejection, completeness checks, audit records, secret scanning | Data steward / all developers |
| Serve | Operational projections and historical files → API, SQL, dashboard and AI evidence | Data API errors, writer lag, Iceberg commit age, Trino latency, tool failures | Serving / AI developer |
Governance is cross-cutting, not a server. In the demo a single developer may fulfil all roles.

## 3. Deployment design
Docker Compose profiles: `core` (Kafka KRaft single broker, UI, Schema Registry, Flink JM/TM, simulator), `lakehouse` (MinIO, bucket init, Iceberg REST catalogue, Trino), `serving` (Astra writer, FastAPI, Streamlit), `ai` (Langflow). M1 starts with core and minimal lakehouse/serving smoke tests. Astra DB external managed service in an accessible region. One persistent Docker volume per broker, catalogue metadata backend and object storage; Flink checkpoint/savepoint bucket separate from warehouse. No assumed volatile catalogue backend: select and test a persistent REST catalogue configuration in M1. Use local named volumes for service config only where appropriate.

| Service | Internal endpoint | Host endpoint (proposed) |
|---|---|---|
| Kafka | kafka:29092 | localhost:9092 |
| Kafka UI | kafka-ui:8080 | localhost:8080 |
| Schema Registry | schema-registry:8081 | localhost:8081 |
| Flink UI | flink-jobmanager:8081 | localhost:8082 |
| MinIO | minio:9000 | localhost:9000; console 9001 |
| Iceberg REST | iceberg-rest:8181 | localhost:8181 |
| Trino | trino:8080 | localhost:8083 |
| FastAPI | backend:8000 | localhost:8000 |
| Streamlit | dashboard:8501 | localhost:8501 |
| Langflow | langflow:7860 | localhost:7860 |
Bind host ports to loopback. Docker networks use service names; Kafka advertised listeners differ for host vs containers. One broker, replication factor 1, transaction-state-log replication and minimum ISR 1 for local transactions only. Persistent storage is not high availability.

Suggested local resources: 8 CPU/16 GB available RAM to start incrementally, 12–16 CPU/32–48 GB for full stack, 100 GB free storage. Native ARM64 images preferred on Apple Silicon; any amd64 emulation must be measured. Start with 100 meters during development. No performance claims before testing.

## 4. Processing design
| Job | Inputs | Partition/state | Outputs |
|---|---|---|---|
| J01 validate/enrich | raw meter/feeder/meter-event + topology | keyed by asset; bounded dedup; broadcast small static topology | validated topics, deadletter |
| J02 consumption | validated readings + profiles | key meter; baseline by day type/time slot | anomalies |
| J03 reconciliation | validated meter + feeder readings | key feeder, interval; distinct meter latest revision; supply latest revision | feeder metrics, loss anomalies |
| J04 demand | validated readings + regional profiles | key city, interval; aggregate distinct meters | region metrics, demand anomalies |
| J05 outage | validated meter events | key transformer then feeder; per-meter recent evidence | anomaly, restoration evidence |
| J06 fleet health | validated readings, simulator clock, run controls | keyed meter expected deadline, active/offline flag | dataquality, telemetry anomalies |
| J07 incidents | anomalies, operator commands | key incident correlation identity; monotonic revision | incidents |
| J08 archive | raw/validated/derived/reference topics | independent consumer groups; checkpointed Iceberg append | Bronze/Silver/Gold tables |
J02–J06 may share a deployment but remain separate operators/tests. Topology is seeded and frozen per run for P0, with version/effective time. No live reassignment until P1. Before simulator start, validate reference manifests/counts and initialise each job; unmatched records go to quarantine, not silently dropped. Reference topics compact by full logical identity within a run.

## 5. Time, correctness and lifecycle
- Measurement intervals are UTC half-open [start,end), 30 minutes. Record timestamp for interval readings is interval_end minus 1 ms for window assignment; event_time is measurement end. Feeder joins use exact interval_start/end, not arrival time. Meter events use occurrence time.
- Simulation clock ticks once per simulated minute; elapsed simulated time is independent of wall time. Control publisher emits ticks to every active relevant partition (or an explicit per-key tick fan-out for the 1,000-meter demo); validation forwards progress, downstream watermark policy bounded out-of-order 2 simulated minutes with idle input handling. M1/M3 must test progress on quiet partitions and final interval. A tick must not become a measurement or mask a late event. Historical replay uses a separate run and no live alert side effects.
- Feeder/demand results: emit provisional when supply and sufficient data arrive, or once event clock reaches interval end; mark FINAL when watermark passes end + 5 simulated minutes (coverage still explicit). With 180x, these lateness settings are short wall times; test under burst and tune using fixed fixtures. Retain correction state for 2 simulated hours; revised results after finalisation become CORRECTED. Beyond horizon archive late event and route to reconciliation backlog; no silent drops. Never treat missing data as zero.
- Missing telemetry: preseed all meters and expected first deadline, track latest interval end; use simulated clock fan-out keyed by meter and compare to expected deadline (next interval end + 5 simulated min). Live mode may use processing-time watchdog for stalled producer but classify it separately. No missing-meter incidents if clock is paused. Resume with clock progression; no alerts in history-only mode.
- Outage detection evaluates event-time 60-second evidence windows as events arrive; provisional alerts need not wait on watermark. Count unique meters, correlate transformer then feeder. Late evidence may update same incident. Power-restored events cannot erase newer power-loss evidence; compare event occurrence and sequence. See use cases.
- Dedup: immutable event ID, payload fingerprint, source measurement identity and revision. Duplicate identical events ignored in analytics; conflicting same ID quarantined. State TTL is an optimisation, not unlimited replay dedup; use isolated run for full replay and dedup canonical lake views. A correction has a new event ID and higher revision, replacing prior contribution, not adding to it.

## 6. Serving and failure model
Kafka raw source → validation → derived topics. Enable checkpointing (initial 5s wall for analytics, 30s for archive; test), durable storage and unique transactional IDs. Consumers read_committed; align transaction timeout to checkpoint/restart limits. Astra writer consumes read_committed with manual commits; commits only after successful writes of all required projections, contiguous offsets per partition; retries whole event safely on partial failure. Immutable versioned rows plus descending sort make delayed retries harmless. Current view is latest revision within bucket; no Data API compare-and-set assumed. See data model.

Archive raw independently of validation. Bronze preserves duplicates and bad payloads (string/base64 plus Kafka provenance); Silver and Gold use canonical views to eliminate replay duplicates and select latest revisions. Iceberg commits on successful checkpoints; do not run aggressive snapshot expiration while jobs depend on snapshots. Trino and Flink use same warehouse/catalogue; historical loading has exclusive table writer or separate staging table and merge. Historical-to-live profile publisher validates sample counts, writes new version to compacted Kafka topic and archives historical profile versions. No per-reading remote lookups in Flink.

## 7. Security and observability
Synthetic IDs only, no customer names/addresses. `.env` excluded, scoped Astra token and LLM keys, no tokens in logs or prompts. Local UI on loopback; network/API controls and no unrestricted AI SQL or write tools. Logs include run_id/event_id/correlation_id, Kafka topic/partition/offset and rule/profile version. Metrics: input/output rate, lag, watermark lag, checkpoint duration/failures, late/DLQ counts, Astra retries/throttling, archive snapshot age, Trino latency, LLM tool error/groundedness. Dashboard exposes freshness and degraded status; do not suppress core alerts on AI failure.

## 8. Capacity and limits
1,000 meters × 48/day = 48,000/day; 30-day seed = 1.44M. 180x = 100 average meter events/s; batches can burst to 1,000. 100,000 × 48 = 4.8M/day, 55.6/s real-time average, 1.752B/year. At 1 KiB/event ≈4.92 GB/day at target scale before overhead, ≈1.79 TB/year. 100,000 meters at 180x would yield 10,000/s, not the default demo load. Use explicit throttled scale tests and cost budget; do not load all history into Astra.

## 9. References and compatibility
See `design/validation_gates.md` and `references.md`. Exact image/JAR/SDK versions are a blocking M1 integration gate, not claimed tested by this design.

# M3 implementation and acceptance design

## Logical flow

```mermaid
flowchart LR
 S[M2 simulator] --> K[Kafka raw + reference topics]
 K --> B[J08 Flink independent Bronze archive]
 K --> V[J01 Flink contract + topology validation]
 R[Verified reference snapshot] --> V
 V --> D[Keyed event ID fingerprint state]
 D --> E[Keyed asset revision + clock state]
 V --> Q[DLQ with lossless original bytes]
 D --> Q
 E --> Q
 E --> C[Transactional validated Kafka topics]
 C --> A[Python Astra writer]
 A --> DB[Astra DB Serverless tables]
 C --> J[J08 Flink Silver archive]
 Q --> B
 J --> I[Iceberg Parquet]
 B --> I
 I --> T[Trino canonical SQL views]
 C -. M4 .-> M[Analytics jobs]
```

J01 is keyed stateful DataStream Java; J08 is a separate checkpointed Flink SQL job/consumer, combining independent Bronze/Silver inserts in a statement set. The Python writer consumes Kafka read_committed and uses the same sandbox Data API table conventions validated in M1. No per-reading database call in Flink. Kafka is the recovery/replay boundary, not a cross-system transaction.

## Work packages

| Work package | Implementation |
|---|---|
| V01 | Four raw J01 inputs (meter, feeder, event, clock), plain JSON, key and source provenance; transformer raw archived for later P1 |
| V02 | Strict JSON parsing (including UTF-8, duplicates/trailing tokens), packaged M0 JSON Schemas, aligned interval/quality/run/time/topology/key checks, source_event_id and enrichment; verified reference snapshot |
| V03 | Two independently keyed Flink state stages: (run,event_id) exact raw byte fingerprint, (run,asset) semantic revision and monotonic clock. Deterministic validated IDs; 24h processing-time TTL, no global replay guarantee |
| V04 | Initial actual-readings Astra table + asset metadata; immutable (run,meter,day,interval_end,revision) keys, bounded bulk writes, manual contiguous offsets and retries, PK readback |
| V05 | Bronze byte-preserving independent raw capture; Silver validated event/revision rows and canonical Trino views; S3/REST settings from tested M1 SQL |
| V06 | Repeatable fixture proving T03–05, initial T14/T17 and T26; actual recovery check on dedicated TaskManager plus post-restore duplicate/unique event |

## Important implementation choices

1. **Reference readiness.** `bootstrap` reads exact retained Kafka references using a finite snapshot, including compacted gaps. It compares every run-scoped key and canonical payload hash to the M2 manifest files, validates every schema and topology links, refuses missing or conflicting references. The J01 topology snapshot is immutable and serialized into operators at submission. Profiles are confirmed but not used until M4. This is a concrete consumer-readiness barrier, not just producer ACK.
2. **Dedup/revisions.** Byte-identical retry is ignored (including original timestamp). Conflicting byte payload at same event ID is quarantined; conflict at same logical interval/revision under another ID is also quarantined, and stale revision is rejected. Higher revision is accepted even after clock crosses the interval. First validated occurrence wins; no global Kafka ordering between different input partitions. Revisions may jump rather than requiring contiguous numbers; M4 applies correction state. State is bounded by time-to-live (24h wall clock); the demonstration is bounded and not an unlimited historical replay service. Kafka transaction prefix is unique per run/deployment and used on restore.
3. **Clock routing.** J01 explicitly repartitions all accepted meter readings, asynchronous events and minute clock ticks by (run,meter); monotonic clock is stored in a checkpointed ValueState and forwarded on new `energy.clock.validated.v1` with unchanged clock schema. Quiet meters progress and final tick is observable even if no reading exists. Pausing M2 emits no ticks; processing time alone does not advance clock. This **does not** advance independent Kafka source watermarks or impose read order across topics. M4 must implement 2-min disorder/5-min grace, correction horizon, clock consumer routing and missing-telemetry analytics; no event-time late drop in J01.
4. **Bronze/Silver.** Independent archive stores original Kafka key/value bytes (including invalid UTF-8) and topic, partition, offset, broker timestamp, run hints, parse_status. Syntax status is not validation verdict; DLQ is the rejection verdict with original coordinates. Unattributable keyless junk is retained in Bronze but not assigned to a specific J01 run/DLQ. Silver stores typed common and measurement fields in one physical, event-day partitioned table `silver.validated_events`; views expose meter, feeder, meter event and clock data with parsed ISO timestamps. This small demo consolidation reduces writers and tables; M6 can physically materialize separate Silver/Gold tables. Canonical Bronze dedups Kafka coordinates; canonical Silver first dedups event ID and then selects highest meter interval revision. Raw duplicates remain distinct Kafka offsets; no destructive mutation. Kafka segment retention/compaction before first archive ingestion can lose prior versions; J08 should run before new runs.
5. **Astra.** Only `asset_metadata` and `meter_state_versions` initially, M0 primary key shapes. Asset/read version rows are deterministic. Writes in batches of 50 or fewer; explicit sandbox write opt-in, default row budget 20k per process, bounded 3 attempts for transient HTTP/network failure. A response with errors/incomplete IDs is a failure; offset commit occurs only after the entire selected batch is confirmed. If commit fails, replay same PK. No CAS, no destructive cleanup, no production TTL policy. Latest query uses known partition and CK sort. M5 handles profile/feeder/incident projections, freshness, pagination and API. 
6. **Archive recovery.** J08 Iceberg commits depend on completed checkpoints, separate from Kafka/Astra commit. Raw archive independently accepts malformed records. Physical tables and views are append-only/single writer; never drop/reset or expire active snapshots. Actual cloud and working M1 REST/RustFS/Trino need user validation. M3 does not change the schema of existing topics or infrastructure file.
7. **Limitations.** For demo 1k meters, single broker, one J01 parallel task (rescale later) and one global archive. Stateful Flink tests prove correctness but not 100k scale throughput. M3 does not compute risk scores, losses, outages, demand or AI. No real customer data. The optional default legacy M2 global clock target is deliberately rejected by J01; use meter clock mode for business runs. No engineering or fraud conclusions are drawn.

## Test expectations

`fixture --phase first` deliberately writes:
- One valid 8.7 kWh r1, identical r1 again, conflicting payload under r1 ID, and different ID with same interval/revision.
- Unknown meter, malformed binary payload, wrong Kafka key, negative energy, misaligned interval.
- Valid feeder reading, power-loss event, clock progress for primary and quiet meter.
- Waits until r1 and primary clock committed before publishing valid r2 9.2 kWh (same interval, new ID) and final quiet tick.

Expected 2 validated meter readings (revisions 1 and 2), 1 feeder, 1 meter event, 3 clock records, 7 DLQ; Bronze exact source coordinates/bytes include all and duplicates. Silver canonical and Astra both show r2 9.2 with the same validated event_id. After a witnessed TaskManager restore, exact r1 replay is suppressed and a new reading increments validated meter count to 3; DLQ count unchanged and canonical r2 remains. Tests verify valid output schemas, reference IDs, DLQ reasons/base64, Bronze source bytes, Trino view result and Astra PK lookup. The fixture cannot be reused without a new namespace.

## Reference documentation

- Flink Kafka connector, release 1.20: https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/
- Flink SQL Kafka metadata and key/value: https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/kafka/
- Iceberg 1.9.2 Flink SQL writes and checkpoints: https://iceberg.apache.org/docs/1.9.2/flink-writes/
- Astra Data API table insert semantics: https://docs.datastax.com/en/astra-db-serverless/api-reference/row-methods/insert-many.html
- Astra Data API timestamp and sort types: https://docs.datastax.com/en/astra-db-serverless/api-reference/table-data-types/table-datetime-types.html and https://docs.datastax.com/en/astra-db-serverless/api-reference/sort-rows.html

See evidence/m3 for executed authoring tests and actual limitations. The user acceptance fixture is separate; never treat logs from standalone authoring runtime as proof of the user's own M1 stack or Astra account.

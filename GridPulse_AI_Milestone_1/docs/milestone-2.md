# Milestone 2 technical implementation and acceptance

## Architecture and boundaries

```mermaid
flowchart LR
    A[Seeded topology and load model] --> B[Historical normal readings gz JSONL]
    B --> C[Statistical profile generator]
    A --> D[Simulation clock and scenario engine]
    C --> D
    E[Script or CLI command queue] --> D
    D --> F[JSON Schema validation]
    F --> G[Kafka raw and compacted reference topics]
    F --> H[Offline JSONL rehearsal]
    D --> I[Local ground truth only]
    A --> J[Optional Astra reference projection]
    C --> J
    G -. M3 .-> K[Flink business pipelines]
    K -. M3-M6 .-> L[Astra serving and Iceberg]
    B -. M6 historical loader .-> L
```

M2 creates source evidence, not the detector output. Kafka is the transport/replay substrate, Flink will correlate event-time measurements and compute stateful anomalies in M3/M4, and Iceberg/Trino will serve large historical queries and refreshed baseline profiles in M6. Astra DB will serve recent operational data, entity context and later RAG. No Spark dependency was introduced; this follows the Flink-first Milestone 0 decision. Truth files never flow through the business topics; injected scenarios should be detected from raw data, not their labels.

## Work packages

| ID | Implementation | Evidence |
|---|---|---|
| S01 | Stable hierarchy, reference projection, 100–100k meters in multiples of 100 | Network unit tests, full manifest; 100k topology built/checked |
| S02 | Deterministic residential/commercial/industrial curves, seasonal weekday/weekend factor, seeded variability, statistical profiles by half-hour slot | Repeat full history and exact checksums, profile fixture |
| S03 | Energy accounting separates physical from metered energy; feeder supply = physical/(1-loss fraction) | T01 all 1,440 intervals reconciled; exact injected 500/420 case |
| S04 | UTC minute clock, 30-minute measurements, adjustable acceleration, manual pause/resume, final tick | 271,000 clock records and 9 completed intervals in full offline rehearsal |
| S05 | Scripted/manual anomalies, operational events and late/duplicate/corrected readings | Unit tests plus canonical-check.json assertions |
| S06 | Local historical gzip files, run manifest, separate ground truth with source IDs | Full-history T01 and reproduced hashes |

## Wire contracts (no changes to M0/M1)

| Topic | Event type | Key after run_id + vertical bar |
|---|---|---|
| energy.meter.readings.raw.v1 | METER_READING | meter_id |
| energy.meter.events.raw.v1 | METER_EVENT | meter_id |
| energy.feeder.readings.raw.v1 | FEEDER_READING | feeder_id |
| energy.transformer.readings.raw.v1 | TRANSFORMER_READING | transformer_id |
| energy.asset.topology.v1 | ASSET_TOPOLOGY | asset_id |
| energy.consumption.profiles.v1 | CONSUMPTION_PROFILE | asset_id, day_type, time_slot joined with vertical bars |
| energy.clock.v1 | CLOCK_TICK | target_id |

Stable run IDs are derived from namespace, seed, meter count, history days and start time; historical namespace differs. Event IDs hash the run ID, event type, logical identity, original event time and revision. Asynchronous meter event identity includes event kind and sequence. Meter event/measurement sequences are shared for a meter. A duplicate has the exact same ID, revision, ingress timestamp and value. A correction has a new ID and higher revision for the same logical interval. No per-event Kafka header or registry framing is needed; downstream consumers parse plain JSON stored under the existing schema version. The M1 registry remains available to document/validate the contracts.

Measurement intervals use half-open UTC [start,end); meter and feeder event time equals interval end. Transformers are half-hour snapshots with event_time set to interval end and no explicit interval fields in M0 schema. Power-loss/restoration/low-voltage events use instantaneous simulated event time. Live ingestion_time is the actual wall UTC of first emission; offline ingestion_time is synthetic UTC. At 180x, eight simulated minutes of delay is not eight wall minutes; do not calculate event-time lateness from wall ingestion_time in an accelerated replay. Use clock progression and event_time. Historical and reference seed records use synthetic ingestion timestamp. Simulated time can be ahead of or behind wall time deliberately.

Broker ACK barrier: topology and profile records are sent first, then every minute the engine emits completed measurements and asynchronous events, waits for acknowledgements, emits clock ticks and waits again. This is not a cross-topic Kafka read order, consumer bootstrap readiness, exactly-once end-to-end guarantee or proof of Flink watermark progress. M3 must explicitly route clock ticks to keyed state, handle idle partitions and assert reference completeness before processing measurements. M1 Kafka idempotent producer protects transport retries; intentional replay still requires downstream deduplication. Topology/profiles use M1 compacted topics; clock/raw measurements use M1 retention. Use unique run namespaces for fresh live sessions.

At default rate, one minute every ~1/3 wall second: 3,000 meter clock records/sec on average, plus ~100 meter measurements/sec (burst 1,000 every 30 simulated minutes), plus feeder/transformer readings and sparse async events. The acceleration is a target, not a load benchmark. 100k topology support is separate from the bounded, 1k live demonstration. A global tick option avoids 100k fan-out in isolated producer scale tests, but M3 needs explicit keyed fan-out logic to process it equivalently.

## Modeling assumptions and limits

- Load is synthetic, not a calibrated UK engineering model, tariff, billing or network simulation. Uses UTC slot/day-type, no daylight saving, temperature/weather, solar/export, phase balance, topology changes or real geographic/customer data. Commercial/industrial customer classes use different curves; illustrative 6% technical loss is fixed.
- Canonical fixture calibrations for 1k: MTR-00142 historical samples have specified mean/p95/SD; FDR-012 contains a synthetic heavy commercial cluster and is forced to 420 kWh physical load for the loss scenario; City B weekday slot 26 is normalized to 500 kWh per half-hour. General meters use diurnal curves with random variability. These constraints support exact, explainable demo values; are not real learned relationships.
- Outage tracks powered minutes in an interval. Power-loss events are distinct from missing communications; physical supply can continue while reporting is interrupted, and affected meters still receive simulation clock ticks. Transformer overload models apparent power and temperature; low-voltage event is an illustrative snapshot, not a voltage solver. Tampering example sends a tamper event and reduces reported energy without reducing physical feeder supply. Anomaly inference and coverage-dependent reconciliation occur downstream.
- Reference profiles are computed from generated historical measurements by asset/day type/half-hour slot (residential/commercial/industrial meters measured in kWh, city demand in average kW), with mean, sample SD, p05, p95 and sample_count, version 1. For shorter datasets sample counts and profile coverage differ; no profiles with --days 0. Historical incidents are illustrative separate knowledge fixtures and not sourced from measured anomalies; never represent them as evidence of actual incidents.
- Large-scale performance, new topology versions, schema changes, combined conflicting injections, durable simulator checkpoint/resume, long-running/partition failure handling and live Kafka/Astra integration are not proven by the offline tests. For a complete replay, choose a duration long enough to deliver all delayed readings and corrections (check summary fields). An interrupted/failed run may leave partial records and requires a fresh namespace.
- Optional Astra seeder uses run-scoped primary keys per M0 CQL/Data API design, batch writes, and single-row readback. It requires an explicitly opted-in sandbox; not a production writer, no throttling beyond sequential batches, no verified live Data API integration in this authoring environment. M3/M5 will own full operational projections and replay handling.

## Acceptance gates and evidence

| Gate | Result | Details |
|---|---|---|
| T01 full history and determinism | PASS (offline) | 1,000 meters, 30 days, 1.44M meter rows, all interval balances + expected counts + checksums, repeated identical manifest |
| T02 producer contracts, keys, scenario fixtures | PASS (offline) | 378,499 records (including topology/profiles/ticks), every record validated prior to emission, actual output checked for canonical fixture and exact counts |
| T02 real Kafka integration | PENDING local run | Run canonical producer and verify-kafka; evidence T02-kafka.json produced only when real broker audit succeeds |
| Additional unit tests | PASS | 7 tests; includes 100k topology, full-schema small history, optional injection types, stable IDs, deterministic hashes, Astra projection shape |
| Optional Astra writes | NOT EXECUTED | No sandbox credentials used; user can opt in if desired. Not required for M2 exit. |

Check `evidence/full-history-validation.txt`, `evidence/full-history-repeat.txt`, `evidence/canonical-dry-run.txt`, `evidence/canonical-assertions.txt`, `evidence/unit-tests.txt`, and compact JSON proof copied from the authoring run. Data generation and offline dry run executed in Python; no Docker daemon or live Kafka client/broker were available in this execution workspace. No claim of end-to-end infrastructure throughput, Kafka acknowledgement or Flink incident detection in the authoring run.

Handoff: M3 implementation starts with raw consumer validation, topology enrichment, deduplication, clock wiring/watermark and reference readiness, plus parallel Astra and Iceberg serving paths. It should prove a single reading visible in both serving paths (as specified in M0); M4 builds incident rules using these fixtures and M6 handles 30-day history loading and refreshed profiles.

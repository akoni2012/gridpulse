# Kafka topics and event contracts

All topics use JSON UTF-8 payloads validated against JSON Schema draft 2020-12 files in `contracts/schemas/`. Register schemas with a registry configured for JSON Schema in M1; compatibility checks in CI and producer/consumer validation are required. The raw archive preserves original bytes even when JSON cannot be parsed. This design uses plain JSON payloads for the demo; registry ID/envelope wire format is an M1 choice, not mixed with incompatible serializers. Topic names version the major contract; backward-compatible optional fields use coordinated schema versions; incompatible change creates v2. Strict schemas in the package represent the v1 baseline and must be updated together for optional fields.

## Topic catalogue
Common topic prefix `energy.` and suffix `.v1`. Keys are strings formed by `run_id|logical_key` (no `|` in IDs). Retention 7 days for delete topics in dev, compaction for reference topics (latest for each logical identity); raw data durable in Iceberg. Replication 1 (demo), producer idempotence, `acks=all`. Partition count is an initial local setting.

| Topic (middle segment) | Key after run_id | Partitions | Schema | Producer → consumers |
|---|---|---:|---|---|
| meter.readings.raw | meter_id | 6 | meter_reading | Simulator → J01/J08 |
| meter.events.raw | meter_id | 6 | meter_event | Simulator → J01/J08 |
| feeder.readings.raw | feeder_id | 3 | feeder_reading | Simulator → J01/J08 |
| transformer.readings.raw | transformer_id | 3 | transformer_reading | Simulator → J08; P1 J01 |
| asset.topology | asset_id | 3 | asset_topology | Seeder → J01, writer, J08 |
| consumption.profiles | asset_id + day_type + time_slot | 3 | consumption_profile | Profile publisher → J02/J04, writer, J08 |
| meter.readings.validated | meter_id | 6 | validated_meter_reading | J01 → J02/J03/J04/J06/J08/writer |
| feeder.readings.validated | feeder_id | 3 | feeder_reading | J01 → J03/J08 |
| meter.events.validated | meter_id | 6 | validated_meter_event | J01 → J05/J08 |
| clock | partition target or meter_id (fan-out) | 6 | clock_tick | Simulator clock → J01–J06 as needed |
| feeder.metrics | feeder_id | 3 | feeder_metric | J03 → writer/J08 |
| region.metrics | city_id | 3 | region_metric | J04 → writer/J08 |
| anomalies | asset_id | 3 | anomaly | J02–J06 → J07/writer/J08 |
| incidents | incident_id | 3 | incident | J07 → writer/J08 |
| incident.commands | incident_id | 3 | incident_command | API → J07/J08 |
| dataquality.events | asset_id | 3 | data_quality | J01/J03/J06 → writer/J08 |
| late.events | asset_id | 3 | late_event | J03/J04 → reconciliation backlog/J08 |
| deadletter | event_id or source offset | 3 | deadletter | J01 → J08/operator |

`clock` is a control stream. A clock record is not a reading; M3 must prove that ticks propagate to each relevant input partition or keyed operator using explicit routing/watermark coordination, not merely assume a separate topic advances another source's watermarks. See architecture time policy. For incident commands, J07 routes to the same correlation key as anomaly events using command's asset/type fields and verifies the incident ID. Profiles keyed per slot, not merely meter, to prevent compaction erasing other slots. P1 transformer metrics not in core catalogue.

## Envelope fields
| Field | Type / rule | Meaning |
|---|---|---|
| run_id | nonempty string, UUID format | Isolate seed, live, replay/test runs |
| event_id | nonempty string | Stable immutable identifier; producer retries reuse ID |
| schema_version | integer = 1 | Contract major version |
| event_type | enum per schema | Routing and semantics |
| event_time | UTC RFC3339 date-time | Measurement end for intervals, occurrence otherwise |
| ingestion_time | UTC RFC3339 date-time | Wall-clock first publication time; unchanged on retry |
| revision | integer ≥1 | Version of semantic record, not retry count |

Measurement identity = run_id + source asset + interval_start + interval_end + measurement kind (event IDs may be derived from identity+revision). Corrections have new event_id and increment revision. Producer serialises each asset's sequence where applicable. Validate event_id/payload consistency; exact duplicate ignored, conflict quarantined. Cross-field checks (not expressible in base schemas): 30-minute interval with aligned UTC endpoints; event_time equals interval_end for interval readings, import/export nonnegative; no non-finite JSON numbers; event_time sensible for run; parent linkage valid; revision monotonic per semantic identity; meter coverage arithmetic; ratio null when denominator nonpositive; evidence timestamps and versions valid. JSON Schema format validation is enabled in CI. Clock uses simulated_time; run controls and explicit progress never counted in totals.

## Contract field semantics
- Meter reading: import_kwh/export_kwh interval energies, sequence_number device ordering, quality_status ACTUAL/ESTIMATED/INVALID, optional voltage_v/current_a/power_factor. Enriched records add topology IDs/version and customer type. Negative net consumption is valid for export; negative import/export counters are not.
- Feeder reading: supplied_import_kwh/supplied_export_kwh same aligned interval at feeder boundary, quality_status; net supply = import−export. A feeder's supply value is a measured quantity, not sum inferred from meter data.
- Meter event: event_kind POWER_LOSS/POWER_RESTORED/LOW_VOLTAGE/TAMPER_ALERT, sequence, optional voltage, gateway. Enriched version adds topology.
- Transformer reading: interval-independent telemetry temperature_c, apparent_power_kva, rated_kva (P1).
- Topology: asset type, parent and city IDs, optional downstream IDs, expected meter count, effective_at, version, active. Root parent null; hierarchy validated by seed manifest.
- Profile: asset, day_type, slot 0–47, mean/stddev/p05/p95 kWh for meter (kW for region), unit, sample_count, profile_version, effective_at.
- Feeder metric: interval, supplied and accounted net kWh, gross/expected/residual kWh and percentages, actual/expected meter count, coverage, status and rule/topology versions. `accounted_kwh` is only observed actual sum; incomplete final is not fraud evidence.
- Region metric: demand kW, baseline kW, deviation percentage (nullable), coverage, status and profile version.
- Anomaly: anomaly_id, type, asset, severity, condition ACTIVE/CLEARED, heuristic score optional, evidence_refs and evidence object, rule version. Incident: episode ID, incident type/asset, status, primary flag, evidence, rule version and revision, occurred/updated time. `evidence` is a typed-by-use-case flexible object, with numerical invariants checked in tests.
- Data quality: asset, kind, detail, evidence refs. Late event: asset, original event ID, original topic, reason. DLQ: source topic/partition/offset and raw payload/base64 (no credentials), reason. Commands: actor, command ID, episode ID, asset/type and action. Clock: simulated time and target; validate monotonic progression per run.

## Delivery and replay
Consumers use read_committed for transactional derived topics. Dedup by event ID + fingerprint in Flink, by business identity/revision for corrected metrics; Astra immutable projections use deterministic primary keys; Iceberg raw duplicates retained, canonical views dedup. Replay in new run_id with separate consumer groups, checkpoints and live-alert side effects disabled, or explicitly restore saved checkpoint within same run. Avoid mixing historical seed and live stream offsets. Schema and semantic rejection counters observable. Examples are fixtures, not production event logs.

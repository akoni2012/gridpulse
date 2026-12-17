# Data model and serving design

## 1. Identity and ownership
All mutable business objects have a run_id namespace (UUID string), stable asset ID, revision and provenance. Kafka is authoritative for event/lifecycle changes within retention; Iceberg is durable historical archive; Astra DB is a rebuildable projection plus seeded knowledge. Simulator ground truth stays in test fixtures only. Topology authoritative seed manifest; fixed per run. All times UTC. Energy kWh, voltage V, power kW/kVA, percent 0–100 unless signed discrepancy. Use double for demo, numeric tolerance 1e-6; production billing requires precise metrology/decimal policies.

## 2. Entity relationships
```mermaid
erDiagram
 CITY ||--o{ SUBSTATION : contains
 SUBSTATION ||--o{ FEEDER : supplies
 FEEDER ||--o{ TRANSFORMER : supplies
 TRANSFORMER ||--o{ METER : supplies
 METER ||--o{ READING : produces
 FEEDER ||--o{ FEEDER_METRIC : has
 ASSET ||--o{ INCIDENT : concerns
 INCIDENT ||--o{ INCIDENT_REVISION : records
 METER ||--o{ CONSUMPTION_PROFILE : has
```
Asset fields: asset_id, type, parent_id (null for city), city_id, feeder_id, transformer_id, active, rated_kva (optional), gateway_id (meter), customer_type (meter), topology_version, effective_at. IDs: CITY-A/B, SUB-001..004, FDR-001..020, TR-001..100, MTR-00001..01000. For P0 one parent per asset and one connected meter count per interval.

## 3. Astra DB Serverless (vector) keyspace `gridpulse`
Use Data API tables for structured records; vector collections for knowledge. Below PK = partition key; CK = clustering key in listed order. `run_id` text, `day` ISO date text, `revision` bigint, timestamps timestamp, IDs text, metrics double, counts int, flags boolean, evidence JSON text (portable, parse in application). No secondary index needed for required primary-key access. Table schemas are logical, with representative CQL in `design/astra_schema.cql` (M1 verify Data API supported types and query ordering). Avoid unbounded partitions, scans and per-event vectors.

| Table | PK | CK | Important values / query |
|---|---|---|---|
| asset_metadata | run_id, asset_id | — | topology metadata, parent, type, expected counts |
| assets_by_parent | run_id, parent_id | asset_id ASC | type, active, asset attributes; hierarchy traversal |
| meters_by_feeder | run_id, feeder_id | meter_id ASC | transformer, gateway, active, customer type |
| meter_state_versions | run_id, meter_id, day | interval_end DESC, revision DESC | import/export, voltage, event_id, quality; latest in requested day |
| consumption_profiles | run_id, asset_id, day_type, time_slot | profile_version DESC | effective_at, mean, sd, percentiles, sample count |
| feeder_interval_metrics | run_id, feeder_id, day | interval_start DESC, revision DESC | supplied/accounted, gross/expected/residual, coverage, status |
| region_demand_metrics | run_id, city_id, day | interval_start DESC, revision DESC | demand kW, expected, deviation, coverage |
| anomalies_by_asset | run_id, asset_id, day | event_time DESC, anomaly_id ASC, revision DESC | score, type, evidence, rule version |
| incident_revisions | run_id, incident_id | revision DESC | status, asset, evidence, occurred_at, updated_at, primary flag |
| incidents_by_run_day | run_id, opened_day | incident_id ASC | immutable directory pointer for bounded demo incident list |
| incident_timeline | run_id, incident_id | revision ASC | actor, transition, event_id, timestamp |
| meter_health_versions | run_id, meter_id, day | event_time DESC, revision DESC | online/offline/unknown, evidence |
| network_metric_versions | run_id, scope_id, day | event_time DESC, revision DESC | optional aggregate counts / freshness |

**Current-state strategy:** intentionally use immutable version rows rather than blind overwrites or unverified conditional updates. Latest reading = newest interval_end then revision; query active day and previous day(s) within configured run bounds, never sort by arrival time. Latest incident = maximum revision. Data API sort/filter on known partition/CK, confirm order in M1; if SDK doesn't support explicit sort use native CK order with bounded fetch and verify. For dashboard open incidents, enumerate bounded day buckets of the demo run, paginate directory, fetch latest revision for each with bounded concurrency, filter active primary statuses in API; do not write a stale mutable status index. Target ≤500 incident IDs per live run; production needs shard-aware materialised active-incident projection with version fencing. Dashboard summary can use latest Flink aggregate or bounded 1,000-meter lookup; no 100,000 per refresh scan. API caches reference topology only. Retain 7 days of live meter versions and 30-day demo incident/metric history; purge by run/partition via explicit cleanup, test TTL separately if used. Historical seed data is not inserted into meter_state_versions.

**Writer:** per-partition serial commit or contiguous completion tracking; stable PK rows written with deterministic payloads. Insert/upsert semantic for identical row must be verified; no read-then-write CAS assumption. Retry after partial projection writes. Different event IDs with same semantic identity/revision and inconsistent payload quarantined upstream. Never mutate prior revision. A profile version and event revision are separate counters. At-least-once delivery; repeated keys result in same logical row. Directory rows immutable. Incident revision and timeline may be temporarily inconsistent until retry; API returns freshness and tolerates missing projections.

## 4. Vector collections
`engineering_knowledge`: `_id=doc_id:version:chunk_id`, title, document_id, version, section, text, asset_types, incident_types, synthetic=true, source_uri (repo path), embedding_model, `$vector` (dimension determined by chosen embedding model). `historical_incidents`: `_id=incident_id:chunk_id`, incident_type, asset_type, symptoms, root_cause_confirmed, resolution, text, source_ref, synthetic=true, `$vector`. Use one configured model and dimension per collection, cosine similarity, top 5 with metadata filters. Use explicit embedding generation (or validated Vectorize alternative); do not embed raw readings. Versioned knowledge ingestion; exclude test-only ground truth. AI can only cite retrieved IDs, not invented links. Embedding provider and dimension M8 gate.

## 5. Iceberg physical model
Catalogue `iceberg` (Trino), namespaces `bronze`, `silver`, `gold`. Parquet, format v2; append-only revisions. Partition by `day(event_time)` for telemetry, `day(interval_start)` for metric tables, unpartitioned small reference tables. Optional city partition/bucket only after measurement. Bronze: one raw_events table or per-source tables, raw_payload text/base64, topic, partition, offset, ingest_time, run_id nullable (malformed), parse_status. Silver validated_meter_readings, validated_feeder_readings, validated_meter_events, topology_history; include original event_id, revision, quality, enriched topology. Gold feeder_energy_balance, regional_demand, consumption_anomalies, incident_history, meter_consumption_profiles, data_quality_events; each includes run_id and event/result IDs, revision, version, source refs. Canonical views dedup by (run_id, event_id) for identical event replay; for corrected values select greatest revision per measurement identity or metric identity. Preserve raw invalid payloads but never include in Silver. Query filters always include run_id/date.

Historical loader writes separate staging dataset or exclusive batch writer before streaming starts; use same schema and deterministic IDs. Initial 30-day seed ends before live start. Profile calculation reads canonical ACTUAL seed/normal data with minimum sample rules; no injected test labels. Schedule profile publisher manually for demo. Persist profile version history in Gold. Compact small files only after test, avoid removing snapshots needed for active writer recovery. Retention demo 30 days seed + live runs, with run-scoped reset; no blanket deletion in shared environments.

## 6. API design (all paths under /api, run_id required)
| Method/path | Query / response |
|---|---|
| GET /runs/{run_id}/network/summary | counts, latest metrics, freshness |
| GET /runs/{run_id}/meters/{id} | latest reading, state, metadata, profile |
| GET /runs/{run_id}/feeders/{id}/metrics | from/to, paginated latest revisions; coverage |
| GET /runs/{run_id}/regions/{id}/demand | time range, metrics |
| GET /runs/{run_id}/incidents | day range, status, cursor; bounded demo scan of directory |
| GET /runs/{run_id}/incidents/{id} | latest revision and evidence |
| GET /runs/{run_id}/incidents/{id}/timeline | paginated revisions |
| GET /runs/{run_id}/assets/{id}/anomalies | bounded day range |
| GET /runs/{run_id}/assets/{id}/children | topology |
| GET /runs/{run_id}/history/{report} | allowlisted query, typed filters, max 30 days, limit 1000 |
| POST /runs/{run_id}/incidents/{id}/commands | ACK/INVESTIGATE/CLOSE, command_id; 202 accepted, status changes asynchronously |
| POST /runs/{run_id}/simulation/scenarios | scenario name + validated parameters; 202 accepted |
| POST /runs/{run_id}/investigate | question, optional incident_id; structured evidence response |
Error responses: 400 invalid input, 404 missing ID, 409 invalid state/command when known, 503 unavailable source; no invented values. JSON output includes as_of and source references. All endpoints bounded; no unrestricted SQL. UI polls every 2–5 seconds. Demo backend loopback only.

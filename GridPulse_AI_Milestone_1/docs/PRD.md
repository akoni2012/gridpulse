# GridPulse AI — Product Requirements Document

**Version:** 1.0 | **Date:** 16 December 2026 | **Status:** Design baseline, pending owner approval

## 1. Problem and proposition
An electricity distributor managing 100,000 meters lacks timely visibility into unusual consumption, unexplained energy losses, supply interruptions, abnormal regional demand and meter communications failures. GridPulse AI demonstrates how a streamhouse can detect these conditions continuously, preserve historical evidence and support investigation through an AI assistant. This is a synthetic technical demo, not a billing, protection or dispatch system.

## 2. Users and outcomes
| Persona | Need | Success outcome |
|---|---|---|
| Network operator | See live incidents and affected assets | Identify and drill into an incident without manual log inspection |
| Revenue assurance analyst | Reconcile supplied and metered energy | Distinguish gross discrepancy, expected loss, residual and reporting gaps |
| Field engineer | Investigate likely causes | Receive evidence and relevant synthetic procedures, not an unverified diagnosis |
| Data engineer | Replay, inspect and recover streams | Demonstrate isolation of failures and historical traceability |
| Technical demo presenter | Repeat the same scenario on demand | Seed, run, inject, reset and reproduce known results |

## 3. Scope and priorities
**P0 (must deliver):** UC01 consumption anomaly; UC02 feeder reconciliation; UC03 outage detection; UC04 investigation copilot; UC05 missing telemetry; UC06 abnormal regional demand. Supporting scope: topology, simulator, event contracts, Kafka, Flink, Astra DB Serverless Data API, Iceberg, Trino, API, dashboard, historical feedback, observability, recovery.

**P1 (after P0):** UC07 tampering risk, UC08 restoration verification (include basic restoration in UC03 demonstration), UC09 transformer overload. **P2:** UC10 predictive maintenance; UC11 forecast demand; distributed generation, power quality and regulatory reporting. No real customer records, real metering integrations, automated switching, fraud adjudication, billing, Kubernetes, Spark or Debezium in P0.

## 4. Functional requirements
| ID | Requirement | Acceptance reference |
|---|---|---|
| FR01 | Seed deterministic hierarchy: 2 cities, 4 substations, 20 feeders, 100 transformers, 1,000 meters; generate 30 days of historical data | T01 |
| FR02 | Publish normal and injected raw telemetry to Kafka with stable identities, schema and event/ingest timestamps | T02 |
| FR03 | Validate, deduplicate and enrich events in Flink; quarantine malformed and unknown assets | T03–T05 |
| FR04 | Detect consumption deviations using historical time-slot profiles and explain scores | T06 |
| FR05 | Reconcile aligned feeder and meter intervals; publish provisional and corrected results with coverage | T07–T09 |
| FR06 | Detect correlated power-loss events and consolidate affected assets; track basic restoration | T10–T11 |
| FR07 | Detect absent telemetry, distinguish communication loss from confirmed power-loss evidence | T12 |
| FR08 | Detect abnormal regional demand relative to matching time-slot baseline | T13 |
| FR09 | Materialise operational data and incidents in Astra DB through Data API; query by known access patterns | T14–T16 |
| FR10 | Archive raw and curated data in Iceberg; query via Trino and publish versioned historical profiles to Flink | T17–T19 |
| FR11 | Dashboard shows current state, incidents, historical trends and simulation controls | T20 |
| FR12 | AI copilot uses structured tools and vector search with sources, uncertainty and safe recommendations | T21–T23 |
| FR13 | Reset, replay and test scenarios without contaminating another run | T24 |
| FR14 | Recover from writer failure and Flink restart without inflated business metrics | T25–T26 |

## 5. Non-functional requirements
| ID | Design target (not a measured result) | Verification |
|---|---|---|
| NFR01 | At 1,000 meters / 180x, sustain average 100 meter readings/s plus auxiliary events; withstand one 1,000-record burst per interval | T27 |
| NFR02 | P95 raw Kafka arrival to visible validated record ≤5s; per-reading anomaly visible in Astra ≤10s after arrival at nominal load | T27 |
| NFR03 | Outage candidate visible ≤10s wall time after sufficient evidence arrives; feeder preliminary result within 10s of interval data availability; finalisation follows event clock policy | T27 |
| NFR04 | Primary-key Astra reads P95 ≤200ms, representative historical queries P95 ≤5s warmed, AI investigation target ≤20s (external network/provider dependent) | T28 |
| NFR05 | At-least-once Astra projection with deterministic immutable revisions and retry-safe writes; Kafka transactional sink where configured | T15, T25–T26 |
| NFR06 | Secrets excluded from repository, scoped credentials, synthetic identifiers, read-only AI tools, no physical actions | T23, T29 |
| NFR07 | Raw provenance, rule/profile version, topology version, event and processing time retained; distinguish provisional/final/corrected results | T09, T17 |
| NFR08 | Reproducible setup, health checks, bounded reset and seeded fixtures; documented dependency versions | T24, T30 |

## 6. User experience and success metrics
Dashboard: network summary, incident list/detail, meter profile/chart, feeder energy balance, demand and outage/restoration views, historical reports, simulation controls and AI investigation. Show data freshness and evidence; never equate missing data with zero or call unexplained loss theft. Demonstrate 100% expected outcomes on deterministic P0 fixtures, replay without duplicate business results, and source-grounded AI arithmetic. Record false alerts and missed alerts on synthetic evaluation streams; no claims of real-world model accuracy.

## 7. Constraints and assumptions
Thirty-minute consumption intervals, separate asynchronous last-gasp and restoration events, one fixed topology per run, all timestamps UTC, UK-like time-of-day profiles in UTC for demo simplicity (not local billing time). No solar export in normal fixtures, but import/export fields are explicit. Default technical loss 6% is a demonstration assumption, not a network standard. 180x simulation makes one interval 10 seconds; 100,000-meter test uses a separately configured load rate. Cloud credentials, budget, LLM/embedding provider and compatible runtime versions are required in M1/M8. See `design/validation_gates.md`.

## 8. Sign-off
Design is complete enough to begin M1, subject to owner approval and the integration gates. All runtime acceptance tests remain unexecuted at M0. Traceability: `tests/acceptance_matrix.csv` maps the requirements to test cases and milestones.

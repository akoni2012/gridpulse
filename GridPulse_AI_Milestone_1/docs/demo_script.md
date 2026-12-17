# Demonstration playbook (target M9)

## Narrative
A network operator notices Feeder 12 losses, investigates with real-time and historical evidence, then monitors an outage. Show business value first, technology roles as each appears. Total 15 min; use synthetic data only.

## Preflight
Run intended commands `make setup`, `make start`, `make health`, `make seed`, `make demo` (not implemented at M0). Verify new run ID, reference counts, baseline profile version, checkpoint health, Kafka lag, Astra credentials, Iceberg/Trino row count, AI provider and synthetic documents. Seed 30 days before start, choose deterministic fixture seed, freeze topology, set speed 180x. Confirm no active alerts in baseline fixture. Have screenshots/recorded outputs from successful rehearsal as fallback, clearly label if used. Pause simulation during explanation if needed (simulated deadlines pause). Do not send sensitive data to LLM.

| Time | Presenter action | Expected evidence |
|---|---|---|
| 0–1 min | Introduce 100k-meter business, 1k live simulation | Diagram and network topology |
| 1–3 | Start normal stream; inspect Kafka, Flink, dashboard | Meter state and counts; archive query visible after checkpoint |
| 3–5 | Inject 8.7 kWh on MTR-00142 | Baseline p95 1.5, score 100, +480%, incident |
| 5–7 | Inject FDR-012 supply 500 vs actual 420 at 50/50 coverage | Gross 16%, technical 6%, residual 50 kWh/10%, completed interval |
| 7–9 | Run Trino historical trend and compare incident | Historical rows and timestamp; show profile refresh if time allows |
| 9–12 | Ask copilot why FDR-012 abnormal | Structured figures + historical trend + similar synthetic incident and SOP source; no claim of theft |
| 12–14 | Inject FDR-008 full outage, then restoration | 50 distinct meters; one primary feeder incident; 46/50 still open, 50/50 resolved |
| 14–15 | Recap roles and feedback loop | Kafka log, Flink state, Astra Data API + vector, Iceberg, Trino |

## Extended technical scenarios
1. Missing meter MTR-00218: advance clock past deadline, show communication incident, resume readings and resolve. Show missing ≠ outage.
2. Delay one reading in feeder interval; incomplete coverage suppresses actionable loss alert; corrected revision restores completeness. Republish identical event and verify no double count.
3. Stop Astra writer, continue simulator, show Kafka lag and Iceberg commits; restart and show catch-up without duplicate incident IDs. Do not claim broker HA in single-broker demo.
4. Generate regional surge +35%; show demand alert. Run separate 10k/100k rate-controlled load test and display measured latency rather than live scale claim.

## Reset and recovery
Pause producer, stop jobs/writer, preserve logs/checkpoints for debugging; start a new run namespace and consumer groups or explicit clean reset. `make reset` must require confirmation for destructive deletion and only remove demo-owned topics/volumes/partitions, not entire shared Astra DB. Avoid replaying seed on each live start. If AI fails, show verified structured evidence and explain unavailable model. If archive lag, show pending commit/freshness, never fabricate query output.

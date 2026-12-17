# Implementation backlog and milestone gates

Indicative 23–32 developer days from the earlier roadmap, including M0; estimate not commitment. M0 design package is prepared; all runtime gates below remain pending. Assign one owner per milestone even if one developer fulfils all roles. Dependencies are strict gates except where parallelisation is noted.

| Milestone | Depends on | Work packages (IDs) | Exit gate |
|---|---|---|---|
| M0 design | — | D01 PRD, D02 architecture, D03 use cases, D04 data model/contracts, D05 backlog/tests/demo/ADRs | Design package reviewed; open gates assigned |
| M1 infrastructure | M0 | I01 pin image/connector/SDK versions; I02 Compose/Kafka/registry; I03 Flink/checkpoints; I04 MinIO/catalogue/Trino; I05 Astra Data API smoke; I06 Make/health/env | T30; one Flink→Kafka transaction and one Flink→Iceberg→Trino row; Astra versioned row query passes |
| M2 simulator | M1 core | S01 topology seed; S02 deterministic profiles; S03 balanced feeder readings; S04 clock; S05 injection; S06 historical seed/ground truth | T01–T02; reproducible 1,000-meter manifest and historical files |
| M3 vertical slice | M1, M2 | V01 raw topics/contracts; V02 validate/enrich; V03 dedup; V04 Astra initial writer; V05 independent archive; V06 restart tests | T03–T05, T14, T17, initial T26; single reading visible through both serving paths |
| M4 analytics | M3 | A01 consumption; A02 reconciliation/corrections; A03 outage; A04 missing telemetry; A05 demand; A06 incident lifecycle/commands | T06–T13; deterministic fixture suite passes |
| M5 Astra and API | M3; can overlap M4 | O01 final schema; O02 writer routes/manual commits; O03 API access patterns; O04 freshness/error handling; O05 replay and failure tests | T14–T16, T25; all operational reads work |
| M6 lakehouse/Trino | M3, M4 | H01 Bronze/Silver/Gold; H02 canonical views; H03 load 30d; H04 report SQL; H05 historical profile publisher; H06 maintenance | T17–T19; historical feedback updates live state without restart |
| M7 dashboard | M5, M6 | U01 overview; U02 incident details; U03 historical views; U04 scenario controls | T20; complete business flow without CLI |
| M8 copilot | M5, M6 | G01 synthetic knowledge; G02 embeddings; G03 structured tools; G04 Langflow agent; G05 evaluation | T21–T23; 20–30 questions with scored evidence |
| M9 integration | M4–M8 | Q01 regression; Q02 recovery; Q03 scale; Q04 reset; Q05 rehearsal/README | T24–T30 and all P0 acceptance tests; recorded evidence |

## Immediate M1 execution order
1. Inventory machine resources and ARM64 support; agree Astra region, token, budget and LLM later. Create `.env.example`, `.gitignore`, repo structure and version lock manifest.
2. Compose Kafka and registry; create topics using manifest; run producer/consumer and schema rejection smoke test. Set internal/external listeners and single broker transaction config.
3. Compile minimal Java Flink Kafka job with chosen connector; checkpoint to persistent storage; demonstrate read_committed result and restart.
4. Start MinIO and persistent REST catalogue, create warehouse/checkpoint buckets; write one row via Flink and query via Trino; restart catalogue and verify table survives.
5. Create vector-enabled Astra database/keyspace and smoke table; insert identical versioned row twice; test CK descending order, range filter, pagination and stale revision read; validate SDK error handling. No undocumented CAS reliance.
6. Write smoke test runner and record pinned versions and known limitations. Only proceed after compatibility and connectivity gates pass.

## Engineering work item template
Each work package becomes a story/task with ID, owner, dependency, scope, expected contract, test IDs, branch/PR, evidence link and status. Definition of ready: schema and fixture available. Definition of done: unit tests, integration tests, documentation and reproducible commands; no secrets in commits; explicit error handling and bounded resources. Track requirement→test mapping in `tests/acceptance_matrix.csv`.

## Repo layout after M0
`docs/` (this package's Markdown and ADR), `contracts/schemas`, `contracts/examples`, `infrastructure`, `simulator`, `flink-jobs`, `astra-writer`, `astra-db`, `lakehouse`, `analytics`, `backend`, `dashboard`, `ai-copilot`, `tests`, `scripts`. Include `README.md`, `.env.example`, `docker-compose.yml`, `Makefile`. M0 includes design artifacts only; commands are specifications until implemented.

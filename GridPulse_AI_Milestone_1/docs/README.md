# GridPulse AI — Milestone 0 delivery package

**Design baseline v1.0 | 16 December 2026**

A repository-ready requirements and technical design for the synthetic energy distribution streamhouse demo. Core stack: Kafka, Flink, Astra DB Serverless (Data API and vector search), Iceberg/MinIO, Trino, Python/FastAPI, Streamlit and Langflow. Spark and CDC excluded from initial scope. No service is deployed by this package.

## Start here
| File | Purpose |
|---|---|
| [PRD.md](PRD.md) | Scope, users, 14 functional and 8 nonfunctional requirements |
| [architecture.md](architecture.md) | System flows, service boundaries, time, recovery and deployment |
| [use_cases.md](use_cases.md) | Six core use cases, algorithm rules, fixtures and extension scope |
| [data_model.md](data_model.md) | Astra query-first tables, Iceberg model and API contracts |
| [event_contracts.md](event_contracts.md) | 18 Kafka topics, keys, schemas, validation and replay |
| [implementation_plan.md](implementation_plan.md) | M0–M9 backlog, dependencies and gates |
| [demo_script.md](demo_script.md) | 15-minute presentation and resilience scenarios |
| [ADR/](ADR/) | 10 architectural decisions |
| [contracts/](contracts/) | JSON Schema draft 2020-12 and matching examples |
| [design/astra_schema.cql](design/astra_schema.cql) | Representative CQL DDL, not executed |
| [design/validation_gates.md](design/validation_gates.md) | M1+ integration gates and owner decisions |
| [tests/acceptance_matrix.csv](tests/acceptance_matrix.csv) | 30 traceable test cases, all runtime tests pending |
| [references.md](references.md) | Official technical references |

## Milestone 0 status
Design deliverables prepared; schema examples validated using Python jsonschema with format checking. Owner approval pending. Runtime compatibility, Data API query behavior, clock routing, throughput and resilience need verification in M1 onward. Thresholds are configurable synthetic demonstration values, not utility engineering standards. M1 is the next milestone; follow the integration order in the implementation plan.

## Repository integration
Copy Markdown documents and ADRs into `docs/`, contracts into `contracts/`, acceptance matrix into `tests/`, and DDL into `astra-db/schemas/`. If moving documents, update relative links accordingly. Do not commit credentials. The planned make commands and APIs are specifications, not runnable implementations yet.

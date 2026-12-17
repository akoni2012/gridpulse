# Validation gates and risk register

Design reviewed against official documentation (see references). No services deployed at M0; no runtime performance, compatibility or recovery claims. The exact versions are deliberately not pinned without a real integration test. These are blocking M1/M3/M8 gates, not unresolved architecture choices.

| Gate | Decision / risk | Required proof | Owner / due |
|---|---|---|---|
| G01 | Flink + Kafka connector + Iceberg runtime JAR + Java version must match | Pin released compatible versions, compile Kafka source/sink, commit Iceberg row; lock image digests and Maven dependencies | Platform/M1 |
| G02 | Native ARM64 or emulated images, local disk/RAM | Inventory hardware, start Compose profiles, record resource usage, avoid unbounded volumes | Platform/M1 |
| G03 | REST catalogue persistence + S3 credentials/path style | Flink write → Trino read, restart catalogue and storage, verify rows; check selected Trino property names | Platform/M1 |
| G04 | Data API table types, insert replay, clustering order, range and pagination | Use real Astra sandbox, repeat exact PK, insert older revision after newer; latest query returns newer; validate SDK limits and retryable errors | Serving/M1 |
| G05 | Simulation clock propagation and watermarks | Empty partition + last interval test, late correction test, pause/resume missing telemetry test. Choose concrete control-routing implementation; no assumed independent-topic watermark advancement | Streaming/M3 |
| G06 | Reference bootstrap barrier | Job consumes complete manifest and profile version before simulator; missing/invalid references quarantined | Streaming/M3 |
| G07 | Single-broker transactions and checkpoint restore | Verify read_committed and restart; record durable checkpoint location and transaction timeout | Platform/M3 |
| G08 | Data API/cloud cost, throttling and network | Establish budget, bounded concurrency, rate limits, retry and stop policy; scale test separately | Serving/M5 |
| G09 | Iceberg archive checkpoint and compaction | Validate one committed snapshot; canonical views handle duplicate replay; safe maintenance with live jobs | Analytics/M6 |
| G10 | Embedding/LLM provider and tool calling | Choose permitted provider/model/dimension, test retrieval and structured output; record model versions, budget and source IDs | AI/M8 |
| G11 | Detection threshold credibility | Fixtures and holdout synthetic baseline; publish limitations; no real operational or billing conclusions | Product/M4/M9 |
| G12 | Multi-user/production scale | Demo directory-based incident list and local single broker not production patterns; benchmark and redesign before production | Product/post-demo |

## Owner approval decisions
Confirm P0 scope, synthetic-only dataset, 1,000-meter live demonstration, 100,000-meter separate performance test, 6% illustrative loss, 180x speed, UTC baseline simplification, use of Java Flink and Python services, Astra vector-enabled database, no Spark/CDC, Streamlit and Langflow. Approval is not assumed. If cost or hardware limits arise, reduce live meter count, run profiles separately or use preseeded history without sacrificing architecture.

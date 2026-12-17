# Actual authoring validation

All files are synthetic proof from an isolated authoring runtime, not the user's stack.

| Check | Result |
|---|---|
| Maven Java 17 compile, shade and 5 JUnit tests (real Flink keyed-operator test harness including checkpoint restore) | PASS |
| Six Python tests: full M2 reference snapshot validation, bad/missing references, fixture identity, Astra projection, simulated partial failure/offset commit and row budget, catalogue templating | PASS |
| Kafka 3.9.1 + Flink 1.20.2, exact M1 shaded SQL Kafka connector 3.3.0-1.20 | PASS |
| Actual retained reference comparison (226 assets, 4,896 profiles) | PASS |
| Actual J01: T03/T04/T05, quiet-meter final clock, r2 after committed clock | PASS |
| Actual J08: Flink SQL + Iceberg 1.9.2, independent Bronze and Silver checkpoint commits to local Hadoop catalogue | PASS |
| Actual TaskManager stop/start, both jobs restore external file checkpoints, post-restore duplicate suppressed, new reading emitted | PASS |
| PyIceberg read of committed snapshots: exact bytes at 17 raw source positions, invalid UTF-8 preserved, 8 curated records (3 meter revisions), canonical r2=9.2 kWh | PASS |
| M1 Docker Compose, REST catalogue, RustFS/S3 checkpoints and Trino views | PENDING user runtime |
| Astra actual sandbox (T14) | PENDING user opt-in and runtime |

The first runtime trial revealed a classpath incompatibility between raw Kafka client classes and the M1 shaded SQL connector. It was fixed by compiling against the actual shaded connector. Another SQL planning trial found that Flink 1.20 does not generate BIGINT code for JSON_VALUE RETURNING; it was fixed using TRY_CAST on scalar results. The final successful local runtime uses the packaged source/JAR/SQL (only the catalog clause was substituted for local Hadoop/file storage, and service addresses/host orchestration differed). Thus the local runtime was not a proof of the M1 object-store path or the Trino query engine. The actual final local run used Kafka and Flink binaries, not mocked services. A temporary isolated standalone Kafka/Flink run was stopped after verifying committed Iceberg snapshots; PyIceberg read the current manifest, not uncommitted Parquet files.

Files:
- maven-build.txt and python-tests.txt — final test outputs.
- local-integration.txt — real runtime success log (transient IPv6 refusal followed by successful IPv4 connection is observable in this isolated environment).
- fixture.json — generated raw fixture/offsets (synthetic only).
- local-kafka-before.json, local-kafka-after.json — output-schema, routing, count, provenance and canonical revision checks.
- T26-restore.json — actual standalone TaskManager checkpoint restoration; file checkpoint, not S3.
- local-iceberg-snapshot-check.json — committed Iceberg snapshot inspection including original raw bytes and meter revision.

Run your own acceptance per README-M3.md. Only your acceptance-after.json with status PASS (without --skip-astra) closes the gate.

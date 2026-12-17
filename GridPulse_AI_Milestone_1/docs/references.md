# Technical references

Official documentation consulted 16 December 2026; verify against the pinned release at M1. These establish supported capabilities, not that this particular stack has been tested.

- [Flink 1.20 Kafka DataStream connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/) — transaction/checkpoint delivery model; version-specific example, not a version selection.
- [Flink stable Kafka SQL connector](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/table/kafka/) — checkpointing, read_committed, connector semantics.
- [Flink timely stream processing](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/time/) — event time and watermarks.
- [Flink connector overview](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/datastream/overview/) — source/sink recovery guarantees.
- [Iceberg Flink integration](https://iceberg.apache.org/docs/latest/flink/) and [Flink writes](https://iceberg.apache.org/docs/latest/flink-writes/) — compatible runtime and streaming append/checkpoint commits.
- [Trino Iceberg connector](https://trino.io/docs/current/connector/iceberg.html), [catalogues](https://trino.io/docs/current/object-storage/metastores.html), [S3 storage](https://trino.io/docs/current/object-storage/file-system-s3.html) — REST catalogue and MinIO access.
- [Astra database creation](https://docs.datastax.com/en/astra-db-serverless/databases/create-database.html), [Data API tables](https://docs.datastax.com/en/astra-db-serverless/api-reference/tables.html), [Python table update](https://docs.datastax.com/en/astra-db-serverless/api-reference/row-methods/update-python.html), [Data API limits](https://docs.datastax.com/en/astra-db-serverless/api-reference/dataapi-limits.html) — structured tables, vector DB, primary-key update constraints and API limits.
- [Astra vector search](https://docs.datastax.com/en/astra-db-serverless/databases/vector-search.html), [collection creation](https://docs.datastax.com/en/astra-db-serverless/api-reference/collection-methods/create-collection.html) — semantic retrieval.

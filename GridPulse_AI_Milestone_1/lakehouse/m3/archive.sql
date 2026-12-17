-- J08: independent append-only archive. The catalogue clause is copied from the working M1 SQL.
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '10s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'table.dml-sync' = 'false';
SET 'parallelism.default' = '1';
SET 'pipeline.name' = 'm3-j08-archive';
SET 'table.local-time-zone' = 'UTC';
__CATALOG__

CREATE DATABASE IF NOT EXISTS lake.bronze;
CREATE DATABASE IF NOT EXISTS lake.silver;
CREATE TABLE IF NOT EXISTS lake.bronze.raw_events (
    source_topic STRING, source_partition INT, source_offset BIGINT,
    broker_time TIMESTAMP_LTZ(3), key_bytes BYTES, raw_payload BYTES,
    run_id STRING, payload_run_id STRING, parse_status STRING
) WITH ('format-version'='2','write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lake.silver.validated_events (
    run_id STRING, event_id STRING, source_event_id STRING, event_type STRING,
    revision BIGINT, event_time STRING, ingestion_time STRING,
    asset_id STRING, city_id STRING, feeder_id STRING, transformer_id STRING,
    customer_type STRING, topology_version BIGINT, interval_start STRING, interval_end STRING,
    import_kwh DOUBLE, export_kwh DOUBLE, supplied_import_kwh DOUBLE, supplied_export_kwh DOUBLE,
    voltage_v DOUBLE, quality_status STRING, event_kind STRING, sequence_number BIGINT,
    simulated_time STRING,
    kafka_topic STRING, kafka_partition INT, kafka_offset BIGINT,
    broker_time TIMESTAMP_LTZ(3), payload STRING, event_day STRING
) PARTITIONED BY (event_day)
WITH ('format-version'='2','write.format.default'='parquet');

CREATE TEMPORARY TABLE m3_raw (
    k BYTES, v BYTES,
    src_topic STRING METADATA FROM 'topic' VIRTUAL,
    src_partition INT METADATA FROM 'partition' VIRTUAL,
    src_offset BIGINT METADATA FROM 'offset' VIRTUAL,
    ts TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
) WITH (
    'connector'='kafka',
    'topic'='energy.meter.readings.raw.v1;energy.feeder.readings.raw.v1;energy.meter.events.raw.v1;energy.transformer.readings.raw.v1;energy.clock.v1;energy.asset.topology.v1;energy.consumption.profiles.v1;energy.deadletter.v1',
    'properties.bootstrap.servers'='__KAFKA__',
    'properties.group.id'='m3-j08-bronze',
    'properties.isolation.level'='read_committed',
    'scan.startup.mode'='earliest-offset',
    'key.format'='raw',
    'key.fields'='k',
    'value.format'='raw',
    'value.fields-include'='EXCEPT_KEY'
);
CREATE TEMPORARY TABLE m3_curated (
    v STRING,
    src_topic STRING METADATA FROM 'topic' VIRTUAL,
    src_partition INT METADATA FROM 'partition' VIRTUAL,
    src_offset BIGINT METADATA FROM 'offset' VIRTUAL,
    ts TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
) WITH (
    'connector'='kafka',
    'topic'='energy.meter.readings.validated.v1;energy.feeder.readings.validated.v1;energy.meter.events.validated.v1;energy.clock.validated.v1',
    'properties.bootstrap.servers'='__KAFKA__',
    'properties.group.id'='m3-j08-silver',
    'properties.isolation.level'='read_committed',
    'scan.startup.mode'='earliest-offset',
    'format'='raw'
);

EXECUTE STATEMENT SET
BEGIN
INSERT INTO lake.bronze.raw_events
SELECT src_topic,src_partition,src_offset,ts,k,v,
  COALESCE(NULLIF(REGEXP_EXTRACT(CAST(k AS STRING), '^([0-9a-f-]{36})[|]', 1),''),JSON_VALUE(CAST(v AS STRING),'$.run_id')),
  JSON_VALUE(CAST(v AS STRING),'$.run_id'),
  CASE WHEN v IS NULL THEN 'TOMBSTONE' WHEN CAST(v AS STRING) IS JSON OBJECT THEN 'JSON_OBJECT' ELSE 'UNPARSEABLE' END
FROM m3_raw;

INSERT INTO lake.silver.validated_events
SELECT JSON_VALUE(v,'$.run_id'),JSON_VALUE(v,'$.event_id'),
  COALESCE(JSON_VALUE(v,'$.source_event_id'),JSON_VALUE(v,'$.event_id')),
  JSON_VALUE(v,'$.event_type'),TRY_CAST(JSON_VALUE(v,'$.revision') AS BIGINT),
  JSON_VALUE(v,'$.event_time'),JSON_VALUE(v,'$.ingestion_time'),
  COALESCE(JSON_VALUE(v,'$.meter_id'),JSON_VALUE(v,'$.feeder_id'),JSON_VALUE(v,'$.target_id')),
  JSON_VALUE(v,'$.city_id'),JSON_VALUE(v,'$.feeder_id'),JSON_VALUE(v,'$.transformer_id'),
  JSON_VALUE(v,'$.customer_type'),TRY_CAST(JSON_VALUE(v,'$.topology_version') AS BIGINT),
  JSON_VALUE(v,'$.interval_start'),JSON_VALUE(v,'$.interval_end'),
  TRY_CAST(JSON_VALUE(v,'$.import_kwh') AS DOUBLE),TRY_CAST(JSON_VALUE(v,'$.export_kwh') AS DOUBLE),
  TRY_CAST(JSON_VALUE(v,'$.supplied_import_kwh') AS DOUBLE),TRY_CAST(JSON_VALUE(v,'$.supplied_export_kwh') AS DOUBLE),
  TRY_CAST(JSON_VALUE(v,'$.voltage_v') AS DOUBLE),JSON_VALUE(v,'$.quality_status'),
  JSON_VALUE(v,'$.event_kind'),TRY_CAST(JSON_VALUE(v,'$.sequence_number') AS BIGINT),
  JSON_VALUE(v,'$.simulated_time'),src_topic,src_partition,src_offset,ts,v,
  SUBSTRING(JSON_VALUE(v,'$.event_time'),1,10)
FROM m3_curated
WHERE JSON_VALUE(v,'$.run_id') IS NOT NULL AND JSON_VALUE(v,'$.event_id') IS NOT NULL;
END;

-- Execute via Trino, one statement at a time. Physical archive remains append-only.
CREATE OR REPLACE VIEW iceberg.bronze.raw_events_canonical AS
SELECT source_topic,source_partition,source_offset,broker_time,key_bytes,raw_payload,run_id,payload_run_id,parse_status
FROM (
 SELECT *,row_number() OVER(PARTITION BY source_topic,source_partition,source_offset ORDER BY broker_time) AS rn
 FROM iceberg.bronze.raw_events
) WHERE rn=1;

CREATE OR REPLACE VIEW iceberg.silver.events_by_id AS
SELECT run_id,event_id,source_event_id,event_type,revision,event_time,ingestion_time,asset_id,city_id,feeder_id,transformer_id,
 customer_type,topology_version,interval_start,interval_end,import_kwh,export_kwh,supplied_import_kwh,supplied_export_kwh,
 voltage_v,quality_status,event_kind,sequence_number,simulated_time,kafka_topic,kafka_partition,kafka_offset,broker_time,payload,event_day
FROM (
 SELECT *,row_number() OVER(PARTITION BY run_id,event_id,kafka_topic ORDER BY kafka_partition,kafka_offset) AS rn
 FROM iceberg.silver.validated_events
) WHERE rn=1;

CREATE OR REPLACE VIEW iceberg.silver.validated_meter_readings AS
SELECT run_id,asset_id AS meter_id,event_id,source_event_id,revision,CAST(from_iso8601_timestamp(event_time) AS timestamp(6) with time zone) AS event_time,
 CAST(from_iso8601_timestamp(ingestion_time) AS timestamp(6) with time zone) AS ingestion_time,
 CAST(from_iso8601_timestamp(interval_start) AS timestamp(6) with time zone) AS interval_start,CAST(from_iso8601_timestamp(interval_end) AS timestamp(6) with time zone) AS interval_end,
 city_id,feeder_id,transformer_id,customer_type,topology_version,import_kwh,export_kwh,voltage_v,quality_status,sequence_number,
 kafka_topic,kafka_partition,kafka_offset,broker_time,event_day
FROM iceberg.silver.events_by_id WHERE event_type='VALIDATED_METER_READING';

CREATE OR REPLACE VIEW iceberg.silver.meter_readings_canonical AS
SELECT run_id,meter_id,event_id,source_event_id,revision,event_time,ingestion_time,interval_start,interval_end,
 city_id,feeder_id,transformer_id,customer_type,topology_version,import_kwh,export_kwh,voltage_v,quality_status,sequence_number,
 kafka_topic,kafka_partition,kafka_offset,broker_time,event_day
FROM (
 SELECT *,row_number() OVER(PARTITION BY run_id,meter_id,interval_start,interval_end ORDER BY revision DESC,event_id) AS rn
 FROM iceberg.silver.validated_meter_readings
) WHERE rn=1;

CREATE OR REPLACE VIEW iceberg.silver.validated_feeder_readings AS
SELECT run_id,feeder_id,event_id,source_event_id,revision,CAST(from_iso8601_timestamp(interval_start) AS timestamp(6) with time zone) AS interval_start,
 CAST(from_iso8601_timestamp(interval_end) AS timestamp(6) with time zone) AS interval_end,supplied_import_kwh,supplied_export_kwh,quality_status,topology_version,
 kafka_topic,kafka_partition,kafka_offset,event_day
FROM iceberg.silver.events_by_id WHERE event_type='FEEDER_READING';

CREATE OR REPLACE VIEW iceberg.silver.validated_meter_events AS
SELECT run_id,asset_id AS meter_id,event_id,source_event_id,revision,CAST(from_iso8601_timestamp(event_time) AS timestamp(6) with time zone) AS event_time,
 feeder_id,transformer_id,city_id,customer_type,event_kind,sequence_number,voltage_v,kafka_topic,kafka_partition,kafka_offset,event_day
FROM iceberg.silver.events_by_id WHERE event_type='VALIDATED_METER_EVENT';

CREATE OR REPLACE VIEW iceberg.silver.validated_clock_ticks AS
SELECT run_id,asset_id AS meter_id,event_id,CAST(from_iso8601_timestamp(simulated_time) AS timestamp(6) with time zone) AS simulated_time,
 kafka_topic,kafka_partition,kafka_offset,event_day
FROM iceberg.silver.events_by_id WHERE event_type='CLOCK_TICK';

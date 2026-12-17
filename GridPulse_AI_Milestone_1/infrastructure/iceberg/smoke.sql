SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '5s';
SET 'parallelism.default' = '1';
SET 'pipeline.name' = 'm1-lake-__RUN__';
SET 'table.dml-sync' = 'false';
CREATE CATALOG lake WITH (
  'type'='iceberg',
  'catalog-type'='rest',
  'uri'='http://iceberg-rest:8181',
  'warehouse'='s3://warehouse/',
  'io-impl'='org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint'='http://minio:9000',
  's3.path-style-access'='true',
  's3.access-key-id'='gridpulse-local',
  's3.secret-access-key'='gridpulse-local-secret'
);
CREATE DATABASE IF NOT EXISTS lake.m1_smoke;
CREATE TABLE lake.m1_smoke.__TABLE__ (payload STRING) WITH ('format-version'='2', 'write.format.default'='parquet');
CREATE TEMPORARY TABLE smoke_input (payload STRING) WITH (
  'connector'='kafka',
  'topic'='gridpulse.smoke.lake.v1',
  'properties.bootstrap.servers'='kafka:29092',
  'properties.group.id'='m1-lake-__RUN__',
  'properties.isolation.level'='read_committed',
  'scan.startup.mode'='earliest-offset',
  'format'='raw'
);
INSERT INTO lake.m1_smoke.__TABLE__
SELECT payload FROM smoke_input WHERE payload LIKE '__RUN__:%';

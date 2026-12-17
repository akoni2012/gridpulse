# ADR-005 — Iceberg and Trino

Status: proposed design baseline (owner approval pending) | 2026-12-16

## Context
Need historical SQL and portable storage.

## Decision
Iceberg/MinIO persistent REST catalogue, Trino for SQL; separate archive job.

## Alternatives
Kafka retention is insufficient; Spark adds redundant runtime for initial SQL.

## Consequences
Checkpoint-based visibility; maintenance and compatibility proof.

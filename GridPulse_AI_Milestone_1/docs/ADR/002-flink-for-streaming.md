# ADR-002 — Flink for streaming

Status: proposed design baseline (owner approval pending) | 2026-12-16

## Context
Stateful event-time windows, timers, correlation and corrections required.

## Decision
Use Java DataStream and optional Flink SQL; omit Spark from initial demo.

## Alternatives
Spark Structured Streaming overlaps; stateless consumer cannot easily provide stateful semantics.

## Consequences
Maintain compatible Kafka/Iceberg connectors and state/checkpoint tests.

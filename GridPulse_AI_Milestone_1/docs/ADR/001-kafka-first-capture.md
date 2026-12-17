# ADR-001 — Kafka-first capture

Status: proposed design baseline (owner approval pending) | 2026-12-16

## Context
Smart meters generate events, not database changes.

## Decision
Simulator writes to Kafka; no CDC/Debezium in P0.

## Alternatives
DB-first CDC adds a hop and a database with no source-of-truth benefit.

## Consequences
Durable replay and multiple consumers; simulator must handle delivery retries.

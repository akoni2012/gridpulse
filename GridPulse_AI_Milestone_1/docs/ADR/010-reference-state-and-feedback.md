# ADR-010 — Reference state and feedback

Status: proposed design baseline (owner approval pending) | 2026-12-16

## Context
Per-event remote lookups increase latency and failure coupling.

## Decision
Seed frozen topology, compacted Kafka profile updates per slot, Flink managed state; Trino generates historical baselines.

## Alternatives
Astra as Flink state backend or per-reading queries adds remote dependency.

## Consequences
Bootstrap readiness and versioning required; no live reassignment P0.

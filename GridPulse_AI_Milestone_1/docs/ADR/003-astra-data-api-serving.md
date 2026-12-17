# ADR-003 — Astra Data API serving

Status: proposed design baseline (owner approval pending) | 2026-12-16

## Context
Need fast operational lookups and AI vectors, not repeated raw-history scans.

## Decision
Vector-enabled Astra Serverless; structured tables + vector collections; Python writer from Kafka.

## Alternatives
Direct Flink sink couples failures; raw history in Astra adds storage/queries.

## Consequences
At-least-once projections, independent lag; Data API semantics validated in M1.

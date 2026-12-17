# ADR-007 — Tool-based AI

Status: proposed design baseline (owner approval pending) | 2026-12-16

## Context
AI must distinguish facts from hypotheses and retrieve measurements accurately.

## Decision
Read-only structured API tools, allowlisted Trino reports and vector retrieval; Langflow orchestration.

## Alternatives
Vector-only retrieval loses numerical precision; free SQL or physical control risky.

## Consequences
Provider dependency is isolated; evaluate citations, arithmetic and uncertainty.

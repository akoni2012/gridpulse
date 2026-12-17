# ADR-004 — Immutable versioned projections

Status: proposed design baseline (owner approval pending) | 2026-12-16

## Context
Out-of-order writes and partial failures must not regress current state.

## Decision
Append deterministic version rows and query newest; bounded demo incident directory.

## Alternatives
Blind overwrite risks stale state; unverified conditional update is not assumed.

## Consequences
Read amplification and retention cost; production needs fenced materialised views.

# ADR-006 — Synthetic time and scenario isolation

Status: proposed design baseline (owner approval pending) | 2026-12-16

## Context
Live demo must reproduce hours of activity in minutes.

## Decision
UTC event clock at 180x, deterministic seed, run_id, separate test ground truth; explicit progress ticks.

## Alternatives
Wall-clock-only timers and random independent feeder readings invalidate results.

## Consequences
Clock routing and quiet partitions must be tested; no ground-truth leakage.

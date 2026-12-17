# ADR-008 — Demo-scale infrastructure

Status: proposed design baseline (owner approval pending) | 2026-12-16

## Context
Need repeatable workstation deployment, not enterprise HA.

## Decision
Compose profiles, single Kafka broker, local persistent storage, Astra managed; separate scale test.

## Alternatives
Kubernetes and replicated infrastructure increase setup burden.

## Consequences
No HA/SLA claims; native ARM and available disk verified in M1.

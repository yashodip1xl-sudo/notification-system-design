# Notification System Design

Design documents for a multi-channel notification system (push, email, SMS, in-app) supporting ~100M users and ~1B notifications/day.

## Contents

| Document | Description |
|---|---|
| [docs/01-high-level-design.md](docs/01-high-level-design.md) | HLD — requirements, architecture, component breakdown, data model, trade-offs, scaling math, failure handling, evolution path |
| [docs/02-low-level-design.md](docs/02-low-level-design.md) | LLD — API contracts, DB DDL, class design, sequence flows, core pseudocode, cross-cutting details |

## Diagrams

All diagrams use [Mermaid](https://mermaid.js.org/) and render natively on GitHub:

- **HLD** — component architecture (ASCII block diagram)
- **LLD** — class diagram (orchestrator, channel adapters, circuit breaker, retry policy) and sequence diagram for the transactional send happy path

## Quick summary

- **Fully async pipeline**: API Gateway → Kafka (priority-tiered topics) → Orchestrator → Channel Workers → Providers (FCM/APNs, SES/SendGrid, Twilio)
- **Correctness**: at-least-once delivery + deduplication via `idempotency_key` (Redis fast path, durable `dedup_ledger`)
- **User respect**: preference registry, quiet hours, per-user rate limits, grouping/aggregation windows
- **Resilience**: circuit breakers with provider failover, exponential backoff retries, DLQs, resumable campaign fan-out
- **History**: DynamoDB/Cassandra-style store partitioned by `(user_id, created_at)` with 90-day TTL

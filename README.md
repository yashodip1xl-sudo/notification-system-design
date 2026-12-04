# Notification System Design

Design documents for a multi-channel notification system (push, email, SMS, in-app) supporting ~100M users and ~1B notifications/day.

## Contents

| Document | Description |
|---|---|
| [docs/01-high-level-design.md](docs/01-high-level-design.md) | HLD — requirements, architecture, component breakdown, data model, trade-offs, scaling math, failure handling, evolution path |
| [docs/02-low-level-design.md](docs/02-low-level-design.md) | LLD — API contracts, DB DDL, class design, sequence flows, core pseudocode, cross-cutting details |
| [src/test/java/com/notify/notify/ChannelAdapterLspContractTest.java](src/test/java/com/notify/notify/ChannelAdapterLspContractTest.java) | JUnit 5 contract-test suite that verifies LSP compliance for every `ChannelAdapter` implementation |

## Diagrams

All diagrams use [Mermaid](https://mermaid.js.org/) and render natively on GitHub:

- **HLD** — component architecture (ASCII block diagram)
- **LLD** — class diagram (orchestrator, channel adapters, circuit breaker, retry policy) and sequence diagram for the transactional send happy path

## LSP compliance testing

`ChannelAdapterLspContractTest` encodes the `ChannelAdapter` contract (§3.1 of the LLD) as an executable LSP verifier:

- `send()` never returns `null` (no weakened postconditions)
- `accepted=true` → `providerMessageId` present; `accepted=false` → decisive `PERMANENT` classification with an `errorCode`
- only `TransientProviderError` may be thrown (no strengthened preconditions)
- classification is deterministic across repeated calls (suppress-once semantics stay safe)

An abstract `AdapterContractTest` suite is extended once per implementation, and a discovery sweep verifies every adapter registered in the `ProviderRouter`. Meta-tests feed a deliberately broken adapter through the sweep to prove violations are detected. The illustrative stub types at the top of the file are replaced by production imports once the service code exists.

## Quick summary

- **Fully async pipeline**: API Gateway → Kafka (priority-tiered topics) → Orchestrator → Channel Workers → Providers (FCM/APNs, SES/SendGrid, Twilio)
- **Correctness**: at-least-once delivery + deduplication via `idempotency_key` (Redis fast path, durable `dedup_ledger`)
- **User respect**: preference registry, quiet hours, per-user rate limits, grouping/aggregation windows
- **Resilience**: circuit breakers with provider failover, exponential backoff retries, DLQs, resumable campaign fan-out
- **History**: DynamoDB/Cassandra-style store partitioned by `(user_id, created_at)` with 90-day TTL

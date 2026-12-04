# Notification System — High-Level Design (HLD)

## 1. Requirements

### Functional

- Send notifications across channels: **push, email, SMS, in-app**.
- Support triggers from: user actions (comment, like, mention), system events (billing, security), and marketing campaigns.
- Notification preferences per user per channel per event type (opt-in/out, quiet hours).
- Delivery status tracking (queued → sent → delivered → failed/bounced) and retries.
- Read/unread tracking, notification history/inbox.
- Deduplication, grouping (e.g., "5 people liked your post"), rate limiting per user.
- Templates with localization and variable interpolation.
- Scheduled and batch notifications.

### Non-functional

- Scale: ~100M users, ~1B notifications/day (~12K/s avg, ~100K/s peak for campaigns/bursts).
- Latency: < 1s for transactional notifications (push/SMS), best-effort for marketing.
- Availability > 99.9%; **no lost notifications** — at-least-once delivery with dedup on the consumer side.
- Eventually consistent read counts; soft real-time is acceptable for the inbox.

## 2. High-Level Architecture

```
 Producers                        Core Pipeline                      Delivery
┌─────────────┐   ┌──────────────────────────────────────┐   ┌──────────────┐
│ App backend │   │  ┌────────────┐    ┌───────────────┐  │   │ FCM / APNs   │
│ services    ├──▶│  │ API Gateway│───▶│ Event Queue   │  │   │ SES/SendGrid │
│ (REST/gRPC  │   │  │ (auth,     │    │ (Kafka/SQS)   │  │   │ Twilio / SNS │
│  events)    │   │  │  validation)│   └──────┬────────┘  │   └──────▲───────┘
├─────────────┤   │  └────────────┘          │           │          │
│ Scheduled   │   │            ┌─────────────▼─────────┐ │   ┌──────┴───────┐
│ jobs (cron) │   │            │ Orchestrator / Fan-out│ │   │ Channel      │
├─────────────┤   │            │ - resolve user prefs  │ │   │ Workers      │
│ Admin/Camp. │   │            │ - dedup, rate limit   │ │   │ (per channel │
│ console     │   │            │ - template render     │ │   │  autoscaling)│
└─────────────┘   │            │ - fan out to channels │ │   └──────┬───────┘
                  │            └───────┬───────────────┘ │          │
                  │   ┌────────────────▼───────────────┐ │   ┌──────▼───────┐
                  │   │        Notification DB          │ │   │ 3rd-party    │
                  │   │  (templates, prefs, history)    │ │   │ webhooks /   │
                  │   └────────────────┬───────────────┘ │   │ DLR callbacks│
                  │                    │                 │   └──────────────┘
                  │          ┌─────────▼─────────┐       │
                  │          │ Read/Status API + │       │
                  │          │ Real-time (SSE/WS)│       │
                  │          └───────────────────┘       │
                  └──────────────────────────────────────┘
```

## 3. Component Details

### 3.1 Ingestion API

- `POST /v1/notifications` — internal-only (service-to-service, authenticated via mTLS/service tokens).
- Idempotency: caller supplies `idempotency_key` (e.g., `like:{post_id}:{user_id}`); gateway rejects duplicates before enqueueing.
- Validation: event type, recipient user IDs (single, list, or segment reference), payload, priority (`transactional | high | normal | bulk`).
- Response is `202 Accepted` with a notification ID — async all the way down.

### 3.2 Event Queue (Kafka)

- Topics partitioned by `user_id` for ordering guarantees per user.
- Topic tiers by priority: `notifications.transactional`, `notifications.standard`, `notifications.bulk` — prevents a 50M-user campaign from starving password-reset pushes.
- Retention ~7 days for replay after downstream incidents.

### 3.3 Orchestrator (fan-out service)

Stateless consumers that, per notification:

1. **Resolve recipients** — for campaigns, expand a segment into batches of user IDs (cursor-based, resumable; store campaign cursor in DB).
2. **Preference & permission check** — fetch user's channel prefs, quiet hours, blocklists; cache hot users in Redis.
3. **Deduplication** — check Redis (SETNX with TTL) or the dedup table for an existing `dedup_key`.
4. **Rate limiting** — token bucket per user per channel (e.g., max 5 pushes/hour for marketing) enforced in Redis.
5. **Grouping/aggregation** — window events (e.g., 10 min) per `(user, group_key)` and send one digest; implemented with a delayed queue or stream windowing.
6. **Render templates** — pull template version by locale, interpolate variables; render per channel (push payload vs. email HTML).
7. **Fan out** — write one "delivery task" message per channel to channel queues.

### 3.4 Channel Workers

- One worker pool per provider/channel; independently autoscaled (email volume ≫ push volume).
- Wrap providers behind a common `ChannelAdapter` interface so vendors are swappable.
- Exponential backoff retries (e.g., 5 attempts over 1h) on transient failures; move to DLQ after max attempts.
- Circuit breaker per provider; automatic failover between providers (SendGrid → SES).

### 3.5 Status & Callback Service

- Ingests provider webhooks (bounces, complaints, delivery receipts, FCM errors).
- Updates delivery records; triggers fallback logic — e.g., push uninstalled after 24h → fall back to email.
- Suppresses further sends to hard-bounced emails / invalid devices (suppression list).

### 3.6 Read API & Inbox

- `GET /v1/users/{id}/notifications?cursor=...` — paginated inbox.
- `POST /v1/notifications/read` — mark read/read-all; decrements unread badge.
- Real-time badge updates via **SSE or WebSocket** (SSE is simpler; WebSocket if bidirectional needed).
- Writes go through the same pipeline: a "read" event updates DB and pushes an updated count to the client.

## 4. Data Model

```
users_notification_prefs(user_id, event_type, channel, enabled, quiet_hours, PK(user_id, event_type, channel))

notifications(
  id, user_id, type, group_key, payload_json, channel, priority,
  created_at, state,          -- pending|sent|delivered|failed|suppressed
  dedup_key UNIQUE,           -- idempotency + dedup
  INDEX(user_id, created_at DESC)
)

delivery_attempts(id, notification_id, provider, attempt, status, error_code, ts)

templates(id, name, version, locale, channel, subject, body, variables)

campaigns(id, segment_id, template_id, status, cursor, stats)

suppression_list(channel, identifier, reason, ts)
```

**Storage choice:** wide-column store (Cassandra/DynamoDB) or sharded Postgres for history — partition by `(user_id, time)`, TTL old rows (e.g., 90 days of inbox history). Postgres is fine to start; shard by `user_id` beyond ~1TB. Redis for dedup, rate limits, unread counters, and hot pref cache.

## 5. Key Design Decisions & Trade-offs

| Decision | Choice | Why / Trade-off |
|---|---|---|
| Sync vs async | Fully async queue | Isolates spikes, retries; adds latency for status visibility |
| Fan-out timing | Fan-out on write | Simpler read path for inbox; costlier writes for celebrity follow events → hybrid: aggregate "X liked" events for high-fanout actors |
| At-least-once + dedup | Redeliveries possible, dedup via `dedup_key` | Correctness preserved without expensive exactly-once infra |
| Multi-provider | Adapter + circuit breaker | Vendor outages and cost arbitrage; extra config complexity |
| Real-time | SSE for badges, pull for inbox | Cheaper than WS at scale; slight latency on inbox list |

## 6. Failure Handling

- **Provider down:** circuit breaker opens, route to backup provider, alerts on error rate.
- **Queue backpressure:** priority tiers + per-channel autoscaling; bulk tier can be deliberately throttled.
- **Poison messages:** DLQ + replay tooling.
- **Duplicate sends:** idempotency key at ingest + dedup window at orchestrator.
- **Data loss prevention:** Kafka retention + replay; DB writes before provider dispatch so state is recoverable.
- **Graceful degradation:** if the inbox service is slow, pushes still flow (separate path); unread counts can fall back to computed counts.

## 7. Observability

- **Metrics:** send/delivery/failure rate per channel & provider, queue lag per topic, end-to-end latency percentiles, DLQ depth, dedup-hit rate, opt-out rate.
- **Alerts:** delivery success < 95% for 5 min, queue lag > threshold, DLQ > 0 for transactional tier.
- **Tracing:** propagate notification ID through gateway → orchestrator → worker → provider webhook.

## 8. Scaling Math (order of magnitude)

- 1B notifications/day ≈ 12K/s avg, 5–10x peak.
- One notification row ≈ 500B → ~500GB/day raw; with 90-day TTL ≈ 45TB → DynamoDB/Cassandra or sharded Postgres, partitioned by user and pruned by TTL.
- Fan-out: a 50M-recipient campaign at 100K/s takes ~8 min — acceptable, run in off-peak bulk tier.
- Orchestrators and workers are stateless → scale horizontally on queue depth; DB and Kafka partitions are the real ceilings.

## 9. Evolution Path

1. **MVP:** single service, Postgres, one email provider, in-process cron for scheduled sends.
2. **Growth:** split orchestrator/channel workers, add Kafka, Redis dedup/rate limits, second channel (push), preferences service.
3. **Scale:** multi-provider failover, priority tiers, aggregation windows for high-fanout events, read replicas/Cassandra for history, campaign segmentation engine.

# Notification System — Low-Level Design (LLD)

Companion to the [HLD](01-high-level-design.md). Covers API contracts, data schemas, class design, sequence flows, and pseudocode for the core components.

## 1. API Contracts

### 1.1 Internal Send API (service-to-service)

```
POST /v1/notifications
Headers:
  Authorization: Bearer <service-token>     # mTLS or JWT; scoped per calling service
  Idempotency-Key: like:post:9812:user:5521 # required, caller-generated

{
  "type": "post.liked",                     # enum key, see §1.4
  "priority": "standard",                   # transactional | high | standard | bulk
  "recipients": {
    "kind": "user_ids",                     # user_ids | segment
    "user_ids": [5521, 8834],               # max 1,000 inline; use segment above that
    "segment_id": null
  },
  "context": {                              # variables for template interpolation
    "actor_id": 1102,
    "post_id": 9812,
    "post_title": "Kafka retention explained"
  },
  "channels": null,                         # null = use preference-driven default channels
  "send_at": null                           # ISO-8601 for scheduled sends
}

202 →
{
  "notification_id": "ntf_01J8ZK9Q...",
  "state": "queued",
  "deduped": false
}
```

Errors: `400` validation, `401` auth, `409` duplicate `Idempotency-Key` (returns the original `notification_id`), `429` producer throttled.

### 1.2 Inbox / Status API (user-facing)

```
GET  /v1/notifications?cursor=&limit=20        → inbox, newest first
GET  /v1/notifications/unread_count            → {"count": 7}
POST /v1/notifications/read        { "ids": [...] | "all": true }
GET  /v1/notifications/{id}                   → detail + delivery states
GET  /v1/admin/notifications/{id}            → full trace incl. attempts (admin scope)

SSE   /v1/realtime/notifications              → stream: badge_count, new_notification
```

### 1.3 Preferences API

```
GET/PUT /v1/preferences/channels/{channel}     # enabled, address (email/phone/device)
GET/PUT /v1/preferences/events/{type}          # per-channel opt-in/out, quiet_hours
POST    /v1/preferences/unsubscribe/{token}    # one-click from email footers
```

### 1.4 Event Type Registry

Event types are config-driven, not code-driven — adding a new notification requires no deploy:

```yaml
# config/event_types/post.liked.yaml
type: post.liked
group_key: "post:{post_id}"          # events within a group may be aggregated
aggregation:
  window: 10m
  strategy: summarize                 # summarize | digest | none
  template: "post.liked.summary"      # "{count} people liked your post: {post_title}"
channels: [push, in_app, email]       # candidate channels; prefs gate each
default_priority: standard
rate_limit: { channel: push, max: 5, window: 1h }
```

## 2. Database Schemas (DDL)

### 2.1 Postgres (prefs, templates, dedup ledger — consistency-critical)

```sql
CREATE TABLE notification_prefs (
  user_id      BIGINT      NOT NULL,
  event_type   TEXT        NOT NULL,
  channel      TEXT        NOT NULL,   -- push|email|sms|in_app
  enabled      BOOLEAN     NOT NULL DEFAULT true,
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, event_type, channel)
);

CREATE TABLE channel_endpoints (
  user_id      BIGINT      NOT NULL,
  channel      TEXT        NOT NULL,
  endpoint     TEXT        NOT NULL,   -- email addr / E.164 / FCM token / apns token
  endpoint_id  TEXT        NOT NULL,   -- stable id; push tokens rotate
  verified     BOOLEAN     NOT NULL DEFAULT false,
  PRIMARY KEY (user_id, channel, endpoint_id)
);

CREATE TABLE templates (
  name       TEXT NOT NULL,
  version    INT  NOT NULL,
  locale     TEXT NOT NULL,             -- BCP-47
  channel    TEXT NOT NULL,
  subject    TEXT,
  body       TEXT NOT NULL,             -- handlebars-style: "{{actor_name}} liked {{post_title}}"
  status     TEXT NOT NULL,             -- draft|active|retired
  PRIMARY KEY (name, version, locale, channel)
);

CREATE TABLE dedup_ledger (            -- durable dedup; Redis is the fast path
  dedup_key  TEXT PRIMARY KEY,
  notification_id TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### 2.2 DynamoDB / Cassandra (notification history — high write volume, TTL)

```
Table: notifications
  PK: user_id (partition) | SK: created_at (sort, DESC) + notification_id tiebreak
  Attributes: type, group_key, payload, channel_states map[channel → state],
              state, priority, dedup_key (GSI-1 unique: dedup_key → notification),
              read_at, expires_at (TTL = created_at + 90d)

Table: delivery_attempts
  PK: notification_id (partition) | SK: attempt# (sort)
  Attributes: provider, status, error_code, latency_ms, ts

Table: campaigns
  PK: campaign_id
  Attributes: segment_id, template, status, cursor (resumable fan-out),
              sent_count, failed_count
```

### 2.3 Redis Keys

```
dedup:{dedup_key}                 SETNX, TTL 24h        → fast-path idempotency
rl:{user_id}:{channel}:{window}   token bucket / INCR+EXPIRE
pref:{user_id}                    JSON cache of prefs, TTL 5m
unread:{user_id}                  counter, source of truth = DB (rebuilt on drift)
group:{user_id}:{group_key}       buffered event payloads for aggregation window
```

## 3. Class Design

```mermaid
classDiagram
    class NotificationRequest {
        +String type
        +Priority priority
        +Recipients recipients
        +Map~String,String~ context
        +Instant sendAt
        +String idempotencyKey
        +validate()
    }

    class NotificationOrchestrator {
        +process(NotificationEvent)
        -resolveRecipients()
        -enforcePrefs()
        -deduplicate()
        -rateLimit()
        -aggregate()
        -render()
        -fanOut()
    }

    class Deduplicator {
        +isDuplicate(dedupKey) bool
        +record(dedupKey, notificationId)
    }

    class RateLimiter {
        +allow(userId, channel, limit) bool
    }

    class AggregationBuffer {
        +add(groupKey, event)
        +flushIfExpired(groupKey)
    }

    class TemplateRenderer {
        +render(name, version, locale, channel, context) RenderedNotification
    }

    class PreferenceService {
        +getEnabledChannels(userId, type) List~Channel~
        +inQuietHours(userId, channel) bool
    }

    class ChannelAdapter {
        <<interface>>
        +send(Message) DeliveryResult
        +verifyWebhook(payload) WebhookEvent
    }

    class PushAdapter
    class EmailAdapter
    class SmsAdapter

    class ProviderRouter {
        -adapters: List~ChannelAdapter~
        +route(channel, Message) DeliveryResult
        -checkCircuit(provider) bool
    }

    class CircuitBreaker {
        +isOpen(provider) bool
        +recordSuccess(provider)
        +recordFailure(provider)
    }

    class RetryPolicy {
        +nextDelay(attempt) Duration
        +maxAttempts() int
    }

    class DeliveryWorker {
        +consume(DeliveryTask)
        -dispatch()
        -recordAttempt()
        -scheduleRetry()
    }

    class StateMachine {
        +transition(notificationId, State)
    }

    NotificationOrchestrator --> Deduplicator
    NotificationOrchestrator --> RateLimiter
    NotificationOrchestrator --> AggregationBuffer
    NotificationOrchestrator --> TemplateRenderer
    NotificationOrchestrator --> PreferenceService
    NotificationOrchestrator --> StateMachine
    DeliveryWorker --> ProviderRouter
    DeliveryWorker --> RetryPolicy
    DeliveryWorker --> StateMachine
    ProviderRouter --> CircuitBreaker
    ProviderRouter --> PushAdapter
    ProviderRouter --> EmailAdapter
    ProviderRouter --> SmsAdapter
```

### 3.1 Core Interfaces

```java
enum State { QUEUED, FILTERED, AGGREGATING, RENDERED, SENT, DELIVERED, FAILED, SUPPRESSED }
enum Channel { PUSH, EMAIL, SMS, IN_APP }
enum Priority { TRANSACTIONAL, HIGH, STANDARD, BULK }   // maps to Kafka topic tier

interface ChannelAdapter {
    DeliveryResult send(Message msg);              // throws only unrecoverable errors
    Provider provider();
}

record DeliveryResult(boolean accepted, String providerMessageId,
                      FailureKind failure /* TRANSIENT | PERMANENT */, String errorCode) {}
```

Failure classification drives retries: `TRANSIENT` (timeout, 5xx, throttling) → retry with backoff; `PERMANENT` (invalid token, hard bounce, unsubscribed) → mark `SUPPRESSED`, update suppression list, no retry.

### 3.2 State Machine

```
QUEUED ──dedup/pref/rate-limit reject──▶ FILTERED (terminal)
QUEUED ──grouped──▶ AGGREGATING ──window flush──▶ RENDERED
RENDERED ──worker accepted by provider──▶ SENT ──provider DLR──▶ DELIVERED (terminal)
SENT ──bounce/invalid token──▶ SUPPRESSED (terminal)
RENDERED ──retries exhausted / DLQ──▶ FAILED (terminal)
```

All transitions are idempotent DB writes guarded by current-state check (`UPDATE ... WHERE state = 'SENT'`) so concurrent DLR and timeout can't double-apply.

## 4. Sequence Flows

### 4.1 Single transactional notification (happy path)

```mermaid
sequenceDiagram
    participant Svc as Service (post-svc)
    participant GW as Gateway
    participant Q as Kafka (transactional)
    participant O as Orchestrator
    participant R as Redis
    participant DB as Notif DB
    participant W as Push Worker
    participant P as FCM

    Svc->>GW: POST /notifications (Idempotency-Key)
    GW->>R: SETNX dedup:{key} (TTL 24h)
    R-->>GW: ok
    GW->>Q: produce(event)
    GW-->>Svc: 202 {notification_id}
    Q->>O: consume(event)
    O->>R: GET pref:{user_id} (miss → load from DB)
    O->>O: prefs ok, quiet hours ok, rate limit ok
    O->>DB: INSERT notifications (state=RENDERED)
    O->>Q: produce delivery_task(push)
    Q->>W: consume(task)
    W->>P: send push
    P-->>W: 200 message_id
    W->>DB: INSERT attempt, UPDATE state=SENT
    P-->>GW: DLR webhook → state=DELIVERED
```

### 4.2 Aggregation ("5 people liked your post")

1. Orchestrator receives `post.liked` for user 5521 → `group_key = post:9812`.
2. `LPUSH group:{5521}:post:9812` the actor_id, `SET` first-seen timestamp if absent, and **do not emit** a delivery task yet.
3. A delayed flush (Redis keyspace notification on TTL expiry, or a delayed queue) fires at `first_seen + 10m`.
4. Flush reads the list, renders template `post.liked.summary` with `{count, post_title}`, emits one delivery task, `DEL` the group key.
5. Failure mode: if flush consumer crashes, a periodic sweeper scans for group keys older than `2 × window` and flushes them — guarantees no stuck aggregation.

### 4.3 Campaign fan-out (resumable)

```
1. Admin creates campaign (segment=active_users_eu, template, schedule) → state=APPROVED
2. Cron fires: campaign state → RUNNING
3. Campaign Driver loops:
     users = loadSegment(segment_id, cursor, batch=1000)
     for each user: emit standard event to bulk topic
     cursor = last_user; UPDATE campaigns SET cursor
     checkpoint every batch → crash resumes at cursor, no re-sends (dedup as backstop)
4. Completion: sent_count + failed_count == segment_size → state=COMPLETED
```

## 5. Core Pseudocode

### 5.1 Orchestrator consume loop

```python
def process(evt: NotificationEvent):
    if dedup.seen(evt.dedup_key):
        return mark(evt, FILTERED, reason="duplicate")

    channels = prefs.enabled_channels(evt.user_id, evt.type)
    channels = [c for c in channels if not rate_limited(evt.user_id, c, cfg(evt.type))]
    if not channels:
        return mark(evt, FILTERED, reason="prefs_or_rate_limit")

    if quiet_hours_active(evt.user_id, channels):
        schedule_at_local_wake(evt)          # delayed queue for user's morning
        return

    group_key = registry.group_key(evt.type)     # null → no aggregation
    if group_key:
        aggregation_buffer.add(evt.user_id, group_key, evt)   # §4.2
        return

    rendered = {c: renderer.render(evt.type, locale(evt.user_id), c, evt.context)
                for c in channels}
    notif_id = db.insert_notification(evt, rendered, state=RENDERED)
    for c in channels:
        emit_delivery_task(notif_id, c, rendered[c], evt.priority)
```

### 5.2 Delivery worker with retries and failover

```python
RETRY_BASE = 2s; RETRY_MAX = 5

def consume(task: DeliveryTask):
    for attempt in 1..RETRY_MAX:
        provider = router.pick(task.channel)          # skips open circuits
        try:
            res = provider.send(task.message)
            db.record_attempt(task.notif_id, attempt, res)
            if res.accepted:
                state.transition(task.notif_id, SENT); return
            if res.failure == PERMANENT:
                state.transition(task.notif_id, SUPPRESSED)
                suppression.add(task.channel, task.endpoint); return
        except TransientError as e:
            db.record_attempt(task.notif_id, attempt, error=e)

        if attempt == RETRY_MAX:
            state.transition(task.notif_id, FAILED); dlq.emit(task); return
        sleep(backoff = RETRY_BASE * 2**(attempt-1) + jitter)
        router.report_failure(provider)               # feeds circuit breaker

class CircuitBreaker:                                 # per provider
    # consecutive_failures >= 10 in 60s → open 30s, then half-open (probe 1 req)
```

### 5.3 Rate limiter (fixed window, good enough here)

```python
def rate_limited(user_id, channel, rule):
    key = f"rl:{user_id}:{channel}:{now() // rule.window_sec}"
    count = redis.incr(key)
    if count == 1:
        redis.expire(key, rule.window_sec)
    return count > rule.max        # TRANSACTIONAL priority bypasses marketing limits
```

## 6. Cross-Cutting LLD Details

**Idempotency end-to-end.** Gateway `SETNX` (fast path) → `dedup_ledger` unique constraint (durable path, catches Redis loss) → consumers use upsert semantics. Duplicate Kafka redelivery after a crash re-runs `process()`, but dedup + state-machine guards make it a no-op.

**Ordering.** Kafka partitions by `user_id`; per-user events are ordered. Global ordering is not provided and not needed. Aggregation flush uses the same key, so grouped sends also stay ordered per user.

**Unread counter consistency.** Counter lives in Redis; inbox DB `read_at` is the source of truth. A nightly job recomputes counts for users with detected drift (badge mismatch reports from clients). Counter updates use `DECR`-guarded reads so double-read events can't go negative.

**Template rendering safety.** Templates are stored, versioned, and immutable once `active` — a send pins `(name, version)` so mid-campaign edits can't corrupt sends. Variable substitution escapes HTML for email; missing variables fail the render into a retry/DLQ path with an alert rather than sending `"{{actor_name}} liked"`.

**Push token hygiene.** FCM/APNs errors map to: `INVALID_TOKEN` → delete endpoint + mark channel state `SUPPRESSED`; `UNREGISTERED` → same; `QUOTA`/`5XX` → transient retry. Before each push, the worker re-checks the endpoint row still exists (user may have uninstalled mid-queue).

**Webhook ingestion.** Providers sign payloads; verify HMAC before processing, return `200` immediately and process async (providers retry aggressively on non-200 and can storm the service). DLR events carry the provider message ID → resolve to `notification_id` via GSI.

**Multi-region.** Ingestion and pipeline run active-active per user-region (events pinned to the user's home region via routing key); the inbox is served from regional replicas. Providers are global, so delivery workers can be single-region or duplicated per region with region-scoped topics.

**Testing hooks.** `ChannelAdapter` interface makes a `FakeAdapter` trivial in tests; staging config routes all channels to it and records sends. Contract tests per provider adapter run against sandbox provider credentials nightly.

# Notification System — System Design, Built for Real

Learning project for topic 6/30 (Notification system design): transactional outbox from the order flow to Kafka,
a notification orchestrator that applies preferences and creates one idempotent delivery per channel, isolated
Push / Email / SMS topics and worker pools, delivery and attempt tracking
(`PENDING → PROCESSING → ACCEPTED → DELIVERED`, plus `UNKNOWN`, `RETRY_PENDING`, `SUPPRESSED`, `FAILED`,
`BOUNCED`), distributed provider rate limiting, durable retries with backoff + jitter and circuit breakers,
separate OTP vs marketing priority lanes, idempotent provider webhooks, and partitioned delivery history.
The design reference is
[docs/reference/06_Notification_System_Detailed_Explanation.pdf](docs/reference/06_Notification_System_Detailed_Explanation.pdf)
(short version: [06_Notification_System_Short_Summary.pdf](docs/reference/06_Notification_System_Short_Summary.pdf)).

Stack: Java 26, Gradle, Spring Boot 4.1, JPA, PostgreSQL, Liquibase (same as `../youtube`).

## Run locally

- JDK 26: `C:\Users\AZINTELECOM\.jdks\temurin-26.0.2.1` (Project SDK and Gradle JVM in IntelliJ).
- Create the database: `CREATE DATABASE notification;` on `localhost:5433`.
- Set `DB_PASSWORD` (and optionally `DB_URL`, `DB_USERNAME`) in the terminal or IntelliJ run configuration —
  see `.env.example`. No password is stored in the project.
- Start a Kafka broker on `localhost:9092` or set `KAFKA_BOOTSTRAP_SERVERS`.
- Start Redis on `localhost:6379` or set `REDIS_HOST` and `REDIS_PORT`.
- The app listens on port `8083` (`SERVER_PORT`), so it can run next to twitter (`8080`), whatsapp (`8081`)
  and youtube (`8082`).

```
./gradlew bootRun
./gradlew test
./gradlew integrationTest
```

The integration tests use Testcontainers to start PostgreSQL, Kafka and Redis on a running Docker engine.

## Try the notification flow

Publish this JSON as a Kafka record on `order-created`. Use the event ID as the Kafka key.

```json
{"eventId":"f9e93a33-04e5-4df6-b1ec-7b17f9d09039","orderId":42,"userId":7}
```

The orchestrator creates one delivery per channel and publishes jobs for enabled channels. Missing preferences
default to enabled for `ORDER_CREATED`. To suppress SMS for this user, run this before publishing the event.

```sql
INSERT INTO notification_preferences (user_id, notification_type, channel, enabled)
VALUES (7, 'ORDER_CREATED', 'SMS', FALSE)
ON CONFLICT (user_id, notification_type, channel)
DO UPDATE SET enabled = EXCLUDED.enabled, updated_at = CURRENT_TIMESTAMP;
```

Push, Email and SMS workers use a simulated provider. Each successful request reaches `ACCEPTED`; final user
delivery requires a provider confirmation. The `notification_deliveries` and `notification_attempts` tables
show the stored state. Replaying the same event reuses the original deliveries and their routing decisions.
If a worker loses a response or stops before recording acceptance, the replay checks the simulated provider
using the original idempotency key. The real Order Service owns publication of `OrderCreated` from its outbox.

## Provider rate limiting

All worker instances use atomic Redis token buckets. Each simulated provider has a total budget of 5,000
requests per second and 100 burst tokens by default. Set `PUSH_REQUESTS_PER_SECOND`, `EMAIL_REQUESTS_PER_SECOND`
or `SMS_REQUESTS_PER_SECOND` to adjust the total refill rate. The corresponding `*_BURST_CAPACITY` sets the
total burst.

An exhausted bucket pauses the affected Kafka listener and leaves the job eligible for redelivery. When Redis
is unavailable, new sends wait for a quota decision. A provider adapter can report 429 with its `Retry-After`
header to record a shared cooldown. The current simulated provider normally accepts calls, and the integration
test injects a 429 to verify the cooldown and redelivery. A provider with a strict rolling-window quota needs
an algorithm that enforces that window.

Actuator metrics include `notification.provider.quota.denied`, `notification.provider.rate.limited`, and
`notification.delivery.oldest.pending` (seconds per channel from PostgreSQL). To inspect them locally, set
`MANAGEMENT_WEB_EXPOSURE=health,info,metrics`. Kafka consumer lag measures work still queued in Kafka,
including input events that have yet to produce delivery records.

## Try SMS priority

Publish a Kafka record keyed by its event ID to one of the request topics. The request body is the same for
both topics. The topic determines the notification type.

```json
{"eventId":"4616fc5a-c91a-486b-9eed-15ea94410d12","userId":7}
```

| Request topic | Job topic | Default SMS budget |
| --- | --- | --- |
| `sms-otp-requested` | `sms-otp` | 3,000 requests/s and 60 burst tokens |
| `sms-marketing-requested` | `sms-marketing` | 2,000 requests/s and 40 burst tokens, shared with order SMS |

Each request topic and job topic has its own consumer group. `SMS_OTP_SHARE_PERCENT` changes the percentage
reserved for OTP (60 by default). The two buckets always add up to the configured SMS rate and burst budget.
An SMS provider 429 applies one shared cooldown to both buckets.

An explicit enabled `('MARKETING', 'SMS')` preference is required both when planning a marketing job and when
handing it to a provider. To opt out, set `enabled = FALSE` for that preference. A queued marketing job that
reaches its worker after the opt-out becomes `SUPPRESSED` without a send attempt. The worker locks the
preference row during provider handoff to order concurrent opt-outs and sends. A request accepted before the
opt-out can still be reconciled. OTP uses its own preference and defaults to enabled.

## Preference cache consistency

SMS planning can reuse a Redis preference value when its revision matches PostgreSQL in the planning
statement. A cache miss, Redis failure, or stale revision falls back to the database. A cached value
never authorizes a provider handoff. Marketing checks PostgreSQL under the consent lock for each send.
If that check fails, Kafka retains the work for retry. Redis quota checks still apply separately.

PostgreSQL records an invalidation in the same transaction as every preference write or delete, including
direct SQL changes. A separate scheduler leases committed outbox rows, invalidates Redis, and removes the row
after Redis confirms the operation. A failed invalidation becomes eligible again when its lease expires.
Redis keeps the invalidated revision as a temporary marker so delayed fills and out-of-order events cannot
replace a newer entry. Cache values and markers expire after ten minutes.

## Durable delivery retries

The worker commits `RETRY_PENDING` and `next_attempt_at` in PostgreSQL before acknowledging the original
Kafka record. It uses exponential backoff with full jitter and honors the provider's `Retry-After` as a
minimum delay. The scheduler leases due rows with `FOR UPDATE SKIP LOCKED` and publishes them to their original
channel or SMS priority topic. It clears a dispatch after Kafka acknowledges it. An expired lease can be
claimed again after a scheduler crash, and the dispatch token keeps stale Kafka replays from advancing the job.

The defaults are six send attempts and a one-hour age limit. Set `NOTIFICATION_RETRY_MAX_ATTEMPTS`,
`NOTIFICATION_RETRY_MAX_AGE_MS`, `NOTIFICATION_RETRY_BASE_DELAY_MS` or `NOTIFICATION_RETRY_MAX_DELAY_MS`
to tune them. A lost send response triggers a lookup with the original idempotency key before another send.
Permanent rejections and exhausted retries produce a `notification-dlq` event keyed by delivery ID. The event
contains the attempt count and reason. DLQ consumers can deduplicate broker replays by delivery ID.

Resilience4j keeps a circuit breaker per provider in each app instance. An open circuit defers work without
starting a send attempt. Half-open allows two probes, and every actual retry send still takes a Redis permit.
An adapter can report a definite rejection with `ProviderRejectedException`, or a provider throttle with
`ProviderRateLimitedException`. The simulated provider normally succeeds. Integration tests inject failures.

Actuator metrics include `notification.delivery.retry.published`, `notification.delivery.dlq.published`, and
`notification.provider.circuit.state`. A published DLQ record also emits a warning with the delivery ID and reason.

## Provider failover after an ambiguous send

Email and SMS each have a primary and a backup simulated provider. After a timeout, the worker looks up the
original request at its current provider using the original idempotency key.

| Provider lookup | Worker action |
| --- | --- |
| `ACCEPTED` | Keep the original provider and record its message ID. |
| `UNKNOWN` | Schedule another lookup at the same provider. |
| `NOT_ACCEPTED` | Record proof of non-acceptance and durably schedule a send through the backup, if configured. |

A missing simulated request is `UNKNOWN`. The simulator's `confirmNonAcceptance` operation records a terminal
decision that also blocks late sends for that key. Existing acceptances are preserved. Only use `NOT_ACCEPTED`
for an upstream provider response that guarantees the original request cannot be accepted later.

The backup uses its own Redis quota and circuit breaker. SMS keeps its OTP reservation at both providers.
The original delivery ID and attempt/age limits stay in force. Each provider deduplicates within its own
namespace. If the outcome stays unknown until the age limit, the delivery goes to `notification-dlq`.

## Provider webhooks

`POST /webhooks/providers/{providerId}` accepts signed `ACCEPTED`, `DELIVERED`, `BOUNCED`, and `COMPLAINED`
events. Set the corresponding `*_WEBHOOK_SECRET` in the application environment to enable a provider.
The [OpenAPI contract](postman/specs/provider-webhook.yaml) describes signing and response codes. For the
[saved Postman request](postman/collections/provider-webhook/delivered.request.yaml), set `webhookBody`,
`webhookTimestamp`, and `webhookSignature` for the same exact request bytes.

```powershell
postman collection run postman/collections/provider-webhook --environment .\webhook.local.environment.json --no-report-events
```

The service correlates the provider and message ID to a stored attempt. A callback that arrives before that
attempt is visible receives `503` with `Retry-After: 5`. Retry with the same event ID and contents and a fresh
signature. A repeated event has no additional effect. Acknowledged stale events still get `204`.

`DELIVERED` and `BOUNCED` can complete an active delivery. An `ACCEPTED` event cannot move it backwards.
A later complaint can move `DELIVERED` to `COMPLAINED`. A late delivery event preserves `BOUNCED` and
`COMPLAINED`. The webhook receipt records both applied and ignored authenticated events.

## Notification history

`GET /notifications/history` lists the current user's active deliveries, newest first. Supply `from` (inclusive),
`to` (exclusive), and `X-User-Id` through the gateway. `limit` defaults to 50 and accepts 1–100. Pass the returned
`nextCursor` with the same date bounds to continue. See the [OpenAPI contract](postman/specs/notification-history.yaml)
and the [saved Postman request](postman/collections/notification-history/list.request.yaml).

PostgreSQL projects operational deliveries into `notification_history` in the same transaction. The history table
has daily UTC partitions and an index on `(user_id, created_at DESC, delivery_id DESC)`. The date range prunes
partitions, and the cursor resumes from the last `(created_at, delivery_id)` pair.

By default the API serves 90 UTC calendar days, including today. Set `NOTIFICATION_HISTORY_RETENTION_DAYS` to
change the active window. Maintenance prepares upcoming partitions and detaches older partitions into the
`notification_archive` schema. Archive data stays in PostgreSQL. Late provider updates still update the archived
copy. Operational delivery records remain available for retries, duplicate detection, and webhook correlation.

## Authentication (development)

Same as youtube: the caller's id comes from the `X-User-Id` header (the API-gateway pattern, where the gateway
validates the token and forwards the user id). A missing, non-numeric or non-positive value returns `401`.
Controllers get the id with `@CurrentUser long userId`; business code depends only on `CurrentUserProvider`, so
the header implementation can later be swapped for Spring Security / JWT.

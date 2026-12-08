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

An explicit enabled `('MARKETING', 'SMS')` preference is required before publishing a marketing job. OTP uses
its own preference and defaults to enabled. The simulated provider records acceptance of each request.

## Authentication (development)

Same as youtube: the caller's id comes from the `X-User-Id` header (the API-gateway pattern, where the gateway
validates the token and forwards the user id). A missing, non-numeric or non-positive value returns `401`.
Controllers get the id with `@CurrentUser long userId`; business code depends only on `CurrentUserProvider`, so
the header implementation can later be swapped for Spring Security / JWT.

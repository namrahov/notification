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
- The app listens on port `8083` (`SERVER_PORT`), so it can run next to twitter (`8080`), whatsapp (`8081`)
  and youtube (`8082`).

```
./gradlew bootRun
./gradlew test
```

## Authentication (development)

Same as youtube: the caller's id comes from the `X-User-Id` header (the API-gateway pattern, where the gateway
validates the token and forwards the user id). A missing, non-numeric or non-positive value returns `401`.
Controllers get the id with `@CurrentUser long userId`; business code depends only on `CurrentUserProvider`, so
the header implementation can later be swapped for Spring Security / JWT.

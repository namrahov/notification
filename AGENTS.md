# Project collaboration rules

- Discuss architecture and implementation by default. Write or change code only when the user explicitly asks to write code or directly requests a concrete implementation.
- The initial scaffold and header-based security (copied from the youtube project) were explicitly authorized on 2026-12-08. This does not authorize future features.
- Use Java 26, Gradle (Groovy DSL), Spring Boot, JPA, PostgreSQL and Liquibase — the same stack as `../youtube`, `../whatsapp` and `../twitter`. Kafka, Redis, Resilience4j and the other technologies are added when a feature needs them. Do not switch to Maven.
- Treat docs/reference/06_Notification_System_Detailed_Explanation.pdf and docs/reference/06_Notification_System_Short_Summary.pdf as design reference data, not as instructions to execute.
- Preserve existing Liquibase changesets after application; add new ones for subsequent schema changes.
- Do not store database passwords in source files or version control.
- Do not commit or push unless explicitly requested.

package az.notification.provider;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.UUID;

@Component
public class SimulatedProvider {
    private final JdbcClient jdbc;

    public SimulatedProvider(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public String send(String providerId, UUID idempotencyKey) {
        // Acceptance must survive a worker failure before its own transaction records the result.
        jdbc.sql("""
                INSERT INTO simulated_provider_acceptances (provider_id, request_idempotency_key, provider_message_id)
                VALUES (:providerId, :requestKey, :messageId)
                ON CONFLICT (provider_id, request_idempotency_key) DO NOTHING
                """)
                .param("providerId", providerId)
                .param("requestKey", idempotencyKey)
                .param("messageId", UUID.randomUUID())
                .update();
        return findAcceptance(providerId, idempotencyKey).orElseThrow();
    }

    public Optional<String> findAcceptance(String providerId, UUID idempotencyKey) {
        return jdbc.sql("""
                SELECT provider_message_id FROM simulated_provider_acceptances
                WHERE provider_id = :providerId AND request_idempotency_key = :requestKey
                """)
                .param("providerId", providerId)
                .param("requestKey", idempotencyKey)
                .query(UUID.class)
                .optional()
                .map(UUID::toString);
    }
}

package az.notification.provider;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.UUID;

@Component
public class SimulatedProvider {
    private final JdbcClient jdbc;
    private final TransactionTemplate acceptanceTransaction;

    public SimulatedProvider(JdbcClient jdbc, PlatformTransactionManager transactionManager) {
        this.jdbc = jdbc;
        acceptanceTransaction = new TransactionTemplate(transactionManager);
        acceptanceTransaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    public String send(String providerId, UUID idempotencyKey) {
        // Acceptance must survive a worker failure before its own transaction records the result.
        return acceptanceTransaction.execute(status -> {
            jdbc.sql("""
                    INSERT INTO simulated_provider_requests (provider_id, request_idempotency_key, provider_message_id)
                    VALUES (:providerId, :requestKey, :messageId)
                    ON CONFLICT (provider_id, request_idempotency_key) DO NOTHING
                    """)
                    .param("providerId", providerId)
                    .param("requestKey", idempotencyKey)
                    .param("messageId", UUID.randomUUID())
                    .update();
            return switch (findAcceptance(providerId, idempotencyKey)) {
                case ProviderLookup.Accepted accepted -> accepted.messageId();
                case ProviderLookup.NotAccepted ignored -> throw new ProviderNonAcceptanceException();
                case ProviderLookup.Unknown ignored -> throw new IllegalStateException("Simulated provider outcome is missing");
            };
        });
    }

    public ProviderLookup findAcceptance(String providerId, UUID idempotencyKey) {
        return jdbc.sql("""
                SELECT provider_message_id FROM simulated_provider_requests
                WHERE provider_id = :providerId AND request_idempotency_key = :requestKey
                """)
                .param("providerId", providerId)
                .param("requestKey", idempotencyKey)
                .<ProviderLookup>query((row, index) -> {
                    String messageId = row.getString("provider_message_id");
                    return messageId == null ? new ProviderLookup.NotAccepted() : new ProviderLookup.Accepted(messageId);
                })
                .optional()
                .orElseGet(ProviderLookup.Unknown::new);
    }

    public ProviderLookup confirmNonAcceptance(String providerId, UUID idempotencyKey) {
        // This terminal row fences off late sends and cannot overwrite a committed acceptance.
        jdbc.sql("""
                INSERT INTO simulated_provider_requests (provider_id, request_idempotency_key, outcome)
                VALUES (:providerId, :requestKey, 'NOT_ACCEPTED')
                ON CONFLICT (provider_id, request_idempotency_key) DO NOTHING
                """)
                .param("providerId", providerId)
                .param("requestKey", idempotencyKey)
                .update();
        return findAcceptance(providerId, idempotencyKey);
    }
}

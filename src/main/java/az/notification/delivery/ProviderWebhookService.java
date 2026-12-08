package az.notification.delivery;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;

@Service
public class ProviderWebhookService {
    private final DeliveryRepository deliveries;
    private final DeliveryAttemptRepository attempts;
    private final JdbcClient jdbc;

    public ProviderWebhookService(DeliveryRepository deliveries, DeliveryAttemptRepository attempts, JdbcClient jdbc) {
        this.deliveries = deliveries;
        this.attempts = attempts;
        this.jdbc = jdbc;
    }

    @Transactional
    public Outcome receive(String providerId, ProviderWebhookEvent event) {
        var attempt = attempts.findByProviderIdAndProviderMessageId(providerId, event.providerMessageId());
        if (attempt.isEmpty()) {
            return replay(providerId, event).orElse(Outcome.AWAITING_ATTEMPT);
        }
        DeliveryAttempt correlated = attempt.get();
        Delivery delivery = deliveries.findForUpdate(correlated.deliveryId()).orElseThrow();
        if (!record(providerId, event, correlated)) {
            return replay(providerId, event).orElseThrow();
        }
        if (delivery.attemptCount() == correlated.attemptNumber()) {
            transition(delivery, event.type());
        }
        return Outcome.ACKNOWLEDGED;
    }

    private boolean record(String providerId, ProviderWebhookEvent event, DeliveryAttempt attempt) {
        return jdbc.sql("""
                INSERT INTO notification_provider_webhook_events
                    (provider_id, event_id, provider_message_id, event_type, attempt_id)
                VALUES (:providerId, :eventId, :messageId, :type, :attemptId)
                ON CONFLICT (provider_id, event_id) DO NOTHING
                """).param("providerId", providerId)
                .param("eventId", event.eventId())
                .param("messageId", event.providerMessageId())
                .param("type", event.type().name())
                .param("attemptId", attempt.id())
                .update() == 1;
    }

    private Optional<Outcome> replay(String providerId, ProviderWebhookEvent event) {
        return jdbc.sql("""
                SELECT provider_message_id, event_type FROM notification_provider_webhook_events
                WHERE provider_id = :providerId AND event_id = :eventId
                """).param("providerId", providerId)
                .param("eventId", event.eventId())
                .query((row, index) -> event.providerMessageId().equals(row.getString("provider_message_id"))
                        && event.type().name().equals(row.getString("event_type"))
                        ? Outcome.ACKNOWLEDGED : Outcome.EVENT_ID_CONFLICT)
                .optional();
    }

    private static void transition(Delivery delivery, ProviderWebhookEvent.Type event) {
        DeliveryStatus next = switch (delivery.status()) {
            case PENDING, PROCESSING, UNKNOWN, RETRY_PENDING -> reportedStatus(event);
            case ACCEPTED -> event == ProviderWebhookEvent.Type.ACCEPTED ? null : reportedStatus(event);
            case DELIVERED -> event == ProviderWebhookEvent.Type.COMPLAINED ? DeliveryStatus.COMPLAINED : null;
            default -> null;
        };
        if (next != null) {
            delivery.changeStatus(next, Instant.now());
        }
    }

    private static DeliveryStatus reportedStatus(ProviderWebhookEvent.Type event) {
        return switch (event) {
            case ACCEPTED -> DeliveryStatus.ACCEPTED;
            case DELIVERED -> DeliveryStatus.DELIVERED;
            case BOUNCED -> DeliveryStatus.BOUNCED;
            case COMPLAINED -> DeliveryStatus.COMPLAINED;
        };
    }

    public enum Outcome {
        ACKNOWLEDGED, EVENT_ID_CONFLICT, AWAITING_ATTEMPT
    }
}

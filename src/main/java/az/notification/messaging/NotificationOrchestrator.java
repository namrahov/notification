package az.notification.messaging;

import az.notification.delivery.DeliveryPlanning;
import az.notification.delivery.NotificationType;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
public class NotificationOrchestrator {
    private final JsonMapper json;
    private final DeliveryPlanning planning;
    private final KafkaTemplate<String, String> kafka;

    public NotificationOrchestrator(JsonMapper json, DeliveryPlanning planning, KafkaTemplate<String, String> kafka) {
        this.json = json;
        this.planning = planning;
        this.kafka = kafka;
    }

    @KafkaListener(id = "notification-orchestrator", topics = Topics.ORDER_CREATED,
            properties = "max.poll.records=5")
    public void onOrderCreated(String payload) {
        OrderCreated event = json.readValue(payload, OrderCreated.class);
        if (event == null || event.eventId() == null || event.orderId() <= 0 || event.userId() <= 0) {
            throw new IllegalArgumentException("OrderCreated requires an event ID and positive order and user IDs");
        }
        publish(planning.plan(event.eventId(), event.orderId(), event.userId()));
    }

    @KafkaListener(id = "notification-sms-otp-orchestrator", topics = Topics.SMS_OTP_REQUESTED,
            properties = "max.poll.records=5")
    public void onOtpRequested(String payload) {
        onSmsRequested(payload, NotificationType.OTP);
    }

    @KafkaListener(id = "notification-sms-marketing-orchestrator", topics = Topics.SMS_MARKETING_REQUESTED,
            properties = "max.poll.records=5")
    public void onMarketingRequested(String payload) {
        onSmsRequested(payload, NotificationType.MARKETING);
    }

    private void onSmsRequested(String payload, NotificationType type) {
        SmsRequested event = json.readValue(payload, SmsRequested.class);
        if (event == null || event.eventId() == null || event.userId() <= 0) {
            throw new IllegalArgumentException("SmsRequested requires an event ID and a positive user ID");
        }
        publish(planning.planSms(event.eventId(), event.userId(), type));
    }

    private void publish(List<DeliveryPlanning.Job> jobs) {
        // The input offset stays uncommitted until every job is acknowledged. A replay can publish stable IDs again.
        for (DeliveryPlanning.Job job : jobs) {
            String id = job.deliveryId().toString();
            try {
                kafka.send(Topics.forDelivery(job.channel(), job.notificationType()), id, id).get(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while publishing a delivery job", e);
            } catch (ExecutionException | TimeoutException e) {
                throw new IllegalStateException("Delivery job publication was not confirmed", e);
            }
        }
    }

    public record OrderCreated(UUID eventId, long orderId, long userId) {
    }

    public record SmsRequested(UUID eventId, long userId) {
    }
}

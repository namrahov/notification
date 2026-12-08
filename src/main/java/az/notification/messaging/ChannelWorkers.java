package az.notification.messaging;

import az.notification.delivery.Channel;
import az.notification.delivery.DeliveryProcessing;
import az.notification.provider.SimulatedProvider;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.UUID;

@Component
public class ChannelWorkers {
    private final DeliveryProcessing processing;
    private final SimulatedProvider provider;

    public ChannelWorkers(DeliveryProcessing processing, SimulatedProvider provider) {
        this.processing = processing;
        this.provider = provider;
    }

    @KafkaListener(id = "notification-push-worker", topics = Topics.PUSH)
    public void sendPush(String deliveryId) {
        deliver(UUID.fromString(deliveryId), Channel.PUSH, "simulated-push");
    }

    @KafkaListener(id = "notification-email-worker", topics = Topics.EMAIL)
    public void sendEmail(String deliveryId) {
        deliver(UUID.fromString(deliveryId), Channel.EMAIL, "simulated-email");
    }

    @KafkaListener(id = "notification-sms-worker", topics = Topics.SMS)
    public void sendSms(String deliveryId) {
        deliver(UUID.fromString(deliveryId), Channel.SMS, "simulated-sms");
    }

    private void deliver(UUID deliveryId, Channel channel, String providerId) {
        processing.claim(deliveryId, channel, providerId).ifPresent(call -> {
            String providerMessageId;
            try {
                Optional<String> accepted = call.reconcile()
                        ? provider.findAcceptance(call.providerId(), call.idempotencyKey())
                        : Optional.empty();
                providerMessageId = accepted.orElseGet(() -> provider.send(call.providerId(), call.idempotencyKey()));
            } catch (RuntimeException providerFailure) {
                processing.unknown(deliveryId);
                throw new IllegalStateException("Provider outcome is unknown", providerFailure);
            }
            processing.accepted(deliveryId, providerMessageId);
        });
    }
}

package az.notification.messaging;

import az.notification.delivery.Channel;
import az.notification.delivery.DeliveryProcessing;
import az.notification.provider.ProviderRateLimitedException;
import az.notification.provider.SimulatedProvider;
import az.notification.ratelimit.ProviderRateLimiter;
import az.notification.ratelimit.RateLimitDeferredException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.UUID;

@Component
public class ChannelWorkers {
    private final DeliveryProcessing processing;
    private final SimulatedProvider provider;
    private final ProviderRateLimiter rateLimiter;

    public ChannelWorkers(DeliveryProcessing processing, SimulatedProvider provider, ProviderRateLimiter rateLimiter) {
        this.processing = processing;
        this.provider = provider;
        this.rateLimiter = rateLimiter;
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
                providerMessageId = sendOrReconcile(call);
            } catch (RateLimitDeferredException deferred) {
                throw deferred;
            } catch (ProviderRateLimitedException rejection) {
                long delay = rateLimiter.defer(call.providerId(), rejection.retryAfter());
                processing.rateLimited(deliveryId, call.attemptNumber());
                throw new RateLimitDeferredException(delay);
            } catch (RuntimeException providerFailure) {
                processing.unknown(deliveryId);
                throw new IllegalStateException("Provider outcome is unknown", providerFailure);
            }
            processing.accepted(deliveryId, providerMessageId);
        });
    }

    private String sendOrReconcile(DeliveryProcessing.ProviderCall call) {
        if (call.reconcile()) {
            Optional<String> previousAcceptance = provider.findAcceptance(call.providerId(), call.idempotencyKey());
            if (previousAcceptance.isPresent()) {
                return previousAcceptance.get();
            }
            rateLimiter.requirePermit(call.providerId());
        }
        return provider.send(call.providerId(), call.idempotencyKey());
    }
}

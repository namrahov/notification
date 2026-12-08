package az.notification.messaging;

import az.notification.delivery.Channel;
import az.notification.delivery.DeliveryFailure;
import az.notification.delivery.DeliveryJob;
import az.notification.delivery.DeliveryProcessing;
import az.notification.delivery.NotificationType;
import az.notification.provider.ProviderCircuitBreakers;
import az.notification.provider.ProviderRateLimitedException;
import az.notification.provider.ProviderRejectedException;
import az.notification.provider.SimulatedProvider;
import az.notification.ratelimit.ProviderRateLimiter;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.Duration;

import static az.notification.ratelimit.RateLimitProperties.SMS_PROVIDER;

@Component
public class ChannelWorkers {
    private final DeliveryProcessing processing;
    private final SimulatedProvider provider;
    private final ProviderRateLimiter rateLimiter;
    private final ProviderCircuitBreakers circuits;

    public ChannelWorkers(DeliveryProcessing processing, SimulatedProvider provider, ProviderRateLimiter rateLimiter,
                          ProviderCircuitBreakers circuits) {
        this.processing = processing;
        this.provider = provider;
        this.rateLimiter = rateLimiter;
        this.circuits = circuits;
    }

    @KafkaListener(id = "notification-push-worker", topics = Topics.PUSH)
    public void sendPush(String deliveryId) {
        deliver(DeliveryJob.parse(deliveryId), Channel.PUSH, NotificationType.ORDER_CREATED, "simulated-push");
    }

    @KafkaListener(id = "notification-email-worker", topics = Topics.EMAIL)
    public void sendEmail(String deliveryId) {
        deliver(DeliveryJob.parse(deliveryId), Channel.EMAIL, NotificationType.ORDER_CREATED, "simulated-email");
    }

    @KafkaListener(id = "notification-sms-worker", topics = Topics.SMS)
    public void sendSms(String deliveryId) {
        deliver(DeliveryJob.parse(deliveryId), Channel.SMS, NotificationType.ORDER_CREATED, SMS_PROVIDER);
    }

    @KafkaListener(id = "notification-sms-otp-worker", topics = Topics.SMS_OTP)
    public void sendSmsOtp(String deliveryId) {
        deliver(DeliveryJob.parse(deliveryId), Channel.SMS, NotificationType.OTP, SMS_PROVIDER);
    }

    @KafkaListener(id = "notification-sms-marketing-worker", topics = Topics.SMS_MARKETING)
    public void sendSmsMarketing(String deliveryId) {
        deliver(DeliveryJob.parse(deliveryId), Channel.SMS, NotificationType.MARKETING, SMS_PROVIDER);
    }

    private void deliver(DeliveryJob job, Channel channel, NotificationType type, String providerId) {
        try {
            circuits.forProvider(providerId).executeRunnable(() -> {
                var call = processing.claim(job, channel, type, providerId).orElseThrow(SkippedJob::new);
                sendOrReconcile(job, call);
            });
        } catch (CallNotPermittedException open) {
            processing.deferOpenCircuit(job, channel, type, circuits.openDuration());
        } catch (ProviderCircuitBreakers.RecordedFailure | SkippedJob finished) {
            // The retry or terminal state is committed, or the record is a stale replay.
        }
    }

    private void sendOrReconcile(DeliveryJob job, DeliveryProcessing.ProviderCall call) {
        if (call.reconcile()) {
            String previousAcceptance;
            try {
                previousAcceptance = provider.findAcceptance(call.providerId(), call.idempotencyKey()).orElse(null);
            } catch (RuntimeException failure) {
                recordFailure(job, call, failure);
                return;
            }
            if (previousAcceptance != null) {
                processing.accepted(job, call.attemptNumber(), previousAcceptance);
                return;
            }
            call = processing.retryAfterLookup(job, call.attemptNumber()).orElseThrow(SkippedJob::new);
        }

        String messageId;
        try {
            messageId = provider.send(call.providerId(), call.idempotencyKey());
        } catch (RuntimeException failure) {
            recordFailure(job, call, failure);
            return;
        }
        processing.accepted(job, call.attemptNumber(), messageId);
    }

    private void recordFailure(DeliveryJob job, DeliveryProcessing.ProviderCall call, RuntimeException failure) {
        if (failure instanceof ProviderRateLimitedException throttled) {
            long wait = rateLimiter.defer(call.providerId(), throttled.retryAfter());
            var reason = call.reconcile() ? DeliveryFailure.OUTCOME_UNKNOWN : DeliveryFailure.RATE_LIMITED;
            processing.recordFailure(job, call.attemptNumber(), reason, Duration.ofMillis(wait));
            return;
        }
        if (!call.reconcile() && failure instanceof ProviderRejectedException rejected) {
            var reason = rejected.retryable() ? DeliveryFailure.TEMPORARY_REJECTION : DeliveryFailure.PERMANENT_REJECTION;
            processing.recordFailure(job, call.attemptNumber(), reason, Duration.ZERO);
            if (!rejected.retryable()) {
                return;
            }
        } else {
            processing.recordFailure(job, call.attemptNumber(), DeliveryFailure.OUTCOME_UNKNOWN, Duration.ZERO);
        }
        throw new ProviderCircuitBreakers.RecordedFailure(failure);
    }

    private static class SkippedJob extends RuntimeException {
    }
}

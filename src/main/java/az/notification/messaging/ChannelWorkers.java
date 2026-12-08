package az.notification.messaging;

import az.notification.delivery.Channel;
import az.notification.delivery.DeliveryFailure;
import az.notification.delivery.DeliveryJob;
import az.notification.delivery.DeliveryProcessing;
import az.notification.delivery.MarketingConsent;
import az.notification.delivery.NotificationType;
import az.notification.provider.ProviderCircuitBreakers;
import az.notification.provider.ProviderLookup;
import az.notification.provider.ProviderNonAcceptanceException;
import az.notification.provider.ProviderRateLimitedException;
import az.notification.provider.ProviderRejectedException;
import az.notification.provider.SimulatedProvider;
import az.notification.ratelimit.ProviderRateLimiter;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Optional;

import static az.notification.provider.ProviderRoutes.EMAIL_PRIMARY;
import static az.notification.provider.ProviderRoutes.SMS_PRIMARY;

@Component
public class ChannelWorkers {
    private final DeliveryProcessing processing;
    private final SimulatedProvider provider;
    private final ProviderRateLimiter rateLimiter;
    private final ProviderCircuitBreakers circuits;
    private final MarketingConsent marketingConsent;

    public ChannelWorkers(DeliveryProcessing processing, SimulatedProvider provider, ProviderRateLimiter rateLimiter,
                          ProviderCircuitBreakers circuits, MarketingConsent marketingConsent) {
        this.processing = processing;
        this.provider = provider;
        this.rateLimiter = rateLimiter;
        this.circuits = circuits;
        this.marketingConsent = marketingConsent;
    }

    @KafkaListener(id = "notification-push-worker", topics = Topics.PUSH)
    public void sendPush(String deliveryId) {
        deliver(DeliveryJob.parse(deliveryId), Channel.PUSH, NotificationType.ORDER_CREATED, "simulated-push");
    }

    @KafkaListener(id = "notification-email-worker", topics = Topics.EMAIL)
    public void sendEmail(String deliveryId) {
        deliver(DeliveryJob.parse(deliveryId), Channel.EMAIL, NotificationType.ORDER_CREATED, EMAIL_PRIMARY);
    }

    @KafkaListener(id = "notification-sms-worker", topics = Topics.SMS)
    public void sendSms(String deliveryId) {
        deliver(DeliveryJob.parse(deliveryId), Channel.SMS, NotificationType.ORDER_CREATED, SMS_PRIMARY);
    }

    @KafkaListener(id = "notification-sms-otp-worker", topics = Topics.SMS_OTP)
    public void sendSmsOtp(String deliveryId) {
        deliver(DeliveryJob.parse(deliveryId), Channel.SMS, NotificationType.OTP, SMS_PRIMARY);
    }

    @KafkaListener(id = "notification-sms-marketing-worker", topics = Topics.SMS_MARKETING)
    public void sendSmsMarketing(String deliveryId) {
        deliver(DeliveryJob.parse(deliveryId), Channel.SMS, NotificationType.MARKETING, SMS_PRIMARY);
    }

    private void deliver(DeliveryJob job, Channel channel, NotificationType type, String primaryProvider) {
        Optional<String> selected = processing.providerFor(job, channel, type, primaryProvider);
        if (selected.isEmpty()) {
            return;
        }
        String providerId = selected.get();
        try {
            circuits.forProvider(providerId).executeRunnable(() -> {
                if (type == NotificationType.MARKETING) {
                    // Claim and hand off under the consent lock. Record the provider outcome after releasing it.
                    Runnable finish = marketingConsent.withLockedPreference(job.deliveryId(), enabled ->
                            dispatch(job, processing.claimMarketing(job, providerId, enabled).orElseThrow(SkippedJob::new)));
                    finish.run();
                } else {
                    var call = processing.claim(job, channel, type, providerId).orElseThrow(SkippedJob::new);
                    dispatch(job, call).run();
                }
            });
        } catch (CallNotPermittedException open) {
            processing.deferOpenCircuit(job, channel, type, circuits.openDuration());
        } catch (ProviderCircuitBreakers.RecordedFailure | SkippedJob finished) {
            // The retry or terminal state is committed, or the record is a stale replay.
        }
    }

    private Runnable dispatch(DeliveryJob job, DeliveryProcessing.ProviderCall call) {
        if (call.reconcile()) {
            return () -> reconcile(job, call);
        }

        String messageId;
        try {
            messageId = provider.send(call.providerId(), call.idempotencyKey());
        } catch (ProviderNonAcceptanceException rejected) {
            return () -> processing.confirmedNonAcceptance(job, call.attemptNumber());
        } catch (RuntimeException failure) {
            return () -> recordFailure(job, call, failure);
        }
        return () -> processing.accepted(job, call.attemptNumber(), messageId);
    }

    private void reconcile(DeliveryJob job, DeliveryProcessing.ProviderCall call) {
        ProviderLookup result;
        try {
            result = provider.findAcceptance(call.providerId(), call.idempotencyKey());
        } catch (RuntimeException failure) {
            recordFailure(job, call, failure);
            return;
        }
        switch (result) {
            case ProviderLookup.Accepted accepted -> processing.accepted(job, call.attemptNumber(), accepted.messageId());
            case ProviderLookup.NotAccepted ignored -> processing.confirmedNonAcceptance(job, call.attemptNumber());
            case ProviderLookup.Unknown ignored -> processing.recordFailure(job, call.attemptNumber(),
                    DeliveryFailure.OUTCOME_UNKNOWN, Duration.ZERO);
        }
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

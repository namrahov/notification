package az.notification.delivery;

import az.notification.provider.ProviderRoutes;
import az.notification.ratelimit.ProviderRateLimiter;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Service
public class DeliveryProcessing {
    private final DeliveryRepository deliveries;
    private final DeliveryAttemptRepository attempts;
    private final ProviderRateLimiter rateLimiter;
    private final RetryPolicy retryPolicy;
    private final MarketingConsent marketingConsent;

    public DeliveryProcessing(DeliveryRepository deliveries, DeliveryAttemptRepository attempts,
                              ProviderRateLimiter rateLimiter, RetryPolicy retryPolicy, MarketingConsent marketingConsent) {
        this.deliveries = deliveries;
        this.attempts = attempts;
        this.rateLimiter = rateLimiter;
        this.retryPolicy = retryPolicy;
        this.marketingConsent = marketingConsent;
    }

    @Transactional(readOnly = true)
    public Optional<String> providerFor(DeliveryJob job, Channel channel, NotificationType type, String primaryProvider) {
        Delivery delivery = deliveries.findById(job.deliveryId())
                .orElseThrow(() -> new IllegalArgumentException("Job refers to an unknown delivery"));
        if (!matches(delivery, job, channel, type)) {
            return Optional.empty();
        }
        if (delivery.activeProviderId() != null) {
            return Optional.of(delivery.activeProviderId());
        }
        DeliveryAttempt attempt = latestAttempt(delivery);
        return Optional.of(attempt == null ? primaryProvider : attempt.providerId());
    }

    @Transactional
    public Optional<ProviderCall> claim(DeliveryJob job, Channel channel, NotificationType type, String providerId) {
        if (type == NotificationType.MARKETING) {
            throw new IllegalArgumentException("Marketing deliveries require a consent decision");
        }
        return claim(job, channel, type, providerId, true);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public Optional<ProviderCall> claimMarketing(DeliveryJob job, String providerId, boolean enabled) {
        return claim(job, Channel.SMS, NotificationType.MARKETING, providerId, enabled);
    }

    private Optional<ProviderCall> claim(DeliveryJob job, Channel channel, NotificationType type, String providerId,
                                        boolean sendAllowed) {
        Delivery delivery = getLockedDelivery(job.deliveryId());
        if (!matches(delivery, job, channel, type)) {
            return Optional.empty();
        }
        Instant now = Instant.now();
        DeliveryAttempt attempt = latestAttempt(delivery);
        String selected = delivery.activeProviderId();
        if (selected == null && attempt != null) {
            selected = attempt.providerId();
        }
        if (selected != null && !selected.equals(providerId)) {
            return Optional.empty();
        }
        boolean reconcile = attempt != null && attempt.needsReconciliation();
        if (!reconcile && !sendAllowed) {
            delivery.changeStatus(DeliveryStatus.SUPPRESSED, now);
            return Optional.empty();
        }
        if (expired(delivery, now)) {
            expire(delivery, now, reconcile);
            return Optional.empty();
        }
        if (reconcile) {
            attempt.markUnknown(now);
            delivery.changeStatus(DeliveryStatus.UNKNOWN, now);
            return Optional.of(call(delivery, attempt, true));
        }
        return start(delivery, providerId, now);
    }

    @Transactional
    public void confirmedNonAcceptance(DeliveryJob job, int attemptNumber) {
        Delivery delivery = getLockedDelivery(job.deliveryId());
        if (!matchesAttempt(delivery, job, attemptNumber)) {
            return;
        }
        Instant now = Instant.now();
        DeliveryAttempt attempt = getAttempt(delivery);
        attempt.markNotAccepted(now);
        Optional<String> backup = ProviderRoutes.backupFor(attempt.providerId());
        if (backup.isEmpty()) {
            delivery.fail(now, DeliveryFailure.PROVIDER_NOT_ACCEPTED);
            return;
        }
        schedule(delivery, now, DeliveryFailure.PROVIDER_NOT_ACCEPTED, Duration.ZERO, false);
        if (delivery.status() == DeliveryStatus.RETRY_PENDING) {
            delivery.selectProvider(backup.get());
        }
    }

    @Transactional
    public void accepted(DeliveryJob job, int attemptNumber, String providerMessageId) {
        Delivery delivery = getLockedDelivery(job.deliveryId());
        if (delivery.attemptCount() != attemptNumber) {
            return;
        }
        DeliveryAttempt attempt = getAttempt(delivery);
        // A late acceptance for this attempt also resolves a retry scheduled while its result was unknown.
        boolean resolvesPendingRetry = delivery.status() == DeliveryStatus.RETRY_PENDING && attempt.needsReconciliation();
        if (matchesAttempt(delivery, job, attemptNumber) || resolvesPendingRetry) {
            Instant now = Instant.now();
            attempt.markAccepted(providerMessageId, now);
            delivery.changeStatus(DeliveryStatus.ACCEPTED, now);
        }
    }

    @Transactional
    public void recordFailure(DeliveryJob job, int attemptNumber, DeliveryFailure failure, Duration minimumDelay) {
        Delivery delivery = getLockedDelivery(job.deliveryId());
        if (!matchesAttempt(delivery, job, attemptNumber)) {
            return;
        }
        Instant now = Instant.now();
        DeliveryAttempt attempt = getAttempt(delivery);
        switch (failure) {
            case OUTCOME_UNKNOWN -> attempt.markUnknown(now);
            case RATE_LIMITED -> attempt.markRateLimited(now);
            case TEMPORARY_REJECTION, PERMANENT_REJECTION -> attempt.markRejected(now);
            default -> throw new IllegalArgumentException("Expected a provider failure");
        }
        if (failure == DeliveryFailure.PERMANENT_REJECTION) {
            delivery.fail(now, failure);
        } else {
            schedule(delivery, now, failure, minimumDelay, attempt.needsReconciliation());
        }
    }

    @Transactional
    public void deferOpenCircuit(DeliveryJob job, Channel channel, NotificationType type, Duration minimumDelay) {
        Delivery delivery = getLockedDelivery(job.deliveryId());
        if (matches(delivery, job, channel, type)) {
            DeliveryAttempt attempt = latestAttempt(delivery);
            boolean reconcile = attempt != null && attempt.needsReconciliation();
            Instant now = Instant.now();
            if (!reconcile && type == NotificationType.MARKETING && !marketingConsent.isEnabled(delivery.id())) {
                delivery.changeStatus(DeliveryStatus.SUPPRESSED, now);
                return;
            }
            schedule(delivery, now, DeliveryFailure.CIRCUIT_OPEN, minimumDelay, reconcile);
        }
    }

    private Optional<ProviderCall> start(Delivery delivery, String providerId, Instant now) {
        if (expired(delivery, now) || retryPolicy.attemptsExhausted(delivery.attemptCount())) {
            delivery.fail(now, expired(delivery, now) ? DeliveryFailure.EXPIRED : DeliveryFailure.ATTEMPTS_EXHAUSTED);
            return Optional.empty();
        }
        rateLimiter.requirePermit(providerId, delivery.notificationType());
        delivery.selectProvider(providerId);
        delivery.startAttempt(now);
        DeliveryAttempt attempt = attempts.save(new DeliveryAttempt(delivery, providerId, now));
        return Optional.of(call(delivery, attempt, false));
    }

    private void schedule(Delivery delivery, Instant now, DeliveryFailure failure, Duration minimum, boolean reconcile) {
        Instant deadline = retryPolicy.deadline(delivery.createdAt());
        if (!now.plus(minimum).isBefore(deadline)) {
            expire(delivery, now, reconcile);
        } else if (!reconcile && retryPolicy.attemptsExhausted(delivery.attemptCount())) {
            delivery.fail(now, DeliveryFailure.ATTEMPTS_EXHAUSTED);
        } else {
            Instant due = retryPolicy.nextAttempt(now, delivery.retryCount(), minimum);
            delivery.scheduleRetry(now, due.isBefore(deadline) ? due : deadline, failure);
        }
    }

    private boolean expired(Delivery delivery, Instant now) {
        return !now.isBefore(retryPolicy.deadline(delivery.createdAt()));
    }

    private void expire(Delivery delivery, Instant now, boolean reconcile) {
        if (reconcile) {
            getAttempt(delivery).markUnknown(now);
        }
        delivery.fail(now, reconcile ? DeliveryFailure.OUTCOME_UNKNOWN : DeliveryFailure.EXPIRED);
    }

    private DeliveryAttempt latestAttempt(Delivery delivery) {
        return delivery.attemptCount() == 0 ? null : getAttempt(delivery);
    }

    private Delivery getLockedDelivery(UUID deliveryId) {
        return deliveries.findForUpdate(deliveryId)
                .orElseThrow(() -> new IllegalArgumentException("Job refers to an unknown delivery"));
    }

    private DeliveryAttempt getAttempt(Delivery delivery) {
        return attempts.findByDeliveryIdAndAttemptNumber(delivery.id(), delivery.attemptCount()).orElseThrow();
    }

    private static boolean matches(Delivery delivery, DeliveryJob job, Channel channel, NotificationType type) {
        if (delivery.channel() != channel || delivery.notificationType() != type) {
            throw new IllegalArgumentException("Job is on the wrong delivery topic");
        }
        return delivery.matches(job) && switch (delivery.status()) {
            case PENDING, RETRY_PENDING, PROCESSING, UNKNOWN -> true;
            default -> false;
        };
    }

    private static boolean matchesAttempt(Delivery delivery, DeliveryJob job, int attemptNumber) {
        return delivery.matches(job) && delivery.attemptCount() == attemptNumber
                && (delivery.status() == DeliveryStatus.PROCESSING || delivery.status() == DeliveryStatus.UNKNOWN);
    }

    private static ProviderCall call(Delivery delivery, DeliveryAttempt attempt, boolean reconcile) {
        return new ProviderCall(attempt.providerId(), attempt.requestIdempotencyKey(), delivery.attemptCount(), reconcile);
    }

    public record ProviderCall(String providerId, UUID idempotencyKey, int attemptNumber, boolean reconcile) {
    }
}

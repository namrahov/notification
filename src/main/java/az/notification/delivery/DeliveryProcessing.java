package az.notification.delivery;

import az.notification.ratelimit.ProviderRateLimiter;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Service
public class DeliveryProcessing {
    private final DeliveryRepository deliveries;
    private final DeliveryAttemptRepository attempts;
    private final ProviderRateLimiter rateLimiter;

    public DeliveryProcessing(DeliveryRepository deliveries, DeliveryAttemptRepository attempts,
                              ProviderRateLimiter rateLimiter) {
        this.deliveries = deliveries;
        this.attempts = attempts;
        this.rateLimiter = rateLimiter;
    }

    @Transactional
    public Optional<ProviderCall> claim(UUID deliveryId, Channel channel, NotificationType type, String providerId) {
        Delivery delivery = getLockedDelivery(deliveryId);
        if (delivery.channel() != channel || delivery.notificationType() != type) {
            throw new IllegalArgumentException("Job is on the wrong delivery topic");
        }
        Instant now = Instant.now();
        return switch (delivery.status()) {
            case PENDING -> {
                rateLimiter.requirePermit(providerId, type);
                delivery.startAttempt(now);
                DeliveryAttempt attempt = attempts.save(new DeliveryAttempt(delivery, providerId, now));
                yield Optional.of(new ProviderCall(attempt.providerId(), attempt.requestIdempotencyKey(),
                        delivery.attemptCount(), false));
            }
            case PROCESSING, UNKNOWN -> {
                DeliveryAttempt attempt = getAttempt(delivery);
                markUnknown(delivery, attempt, now);
                yield Optional.of(new ProviderCall(attempt.providerId(), attempt.requestIdempotencyKey(),
                        delivery.attemptCount(), true));
            }
            default -> Optional.empty();
        };
    }

    @Transactional
    public void accepted(UUID deliveryId, String providerMessageId) {
        Delivery delivery = getLockedDelivery(deliveryId);
        if (isInFlight(delivery)) {
            Instant now = Instant.now();
            getAttempt(delivery).markAccepted(providerMessageId, now);
            delivery.changeStatus(DeliveryStatus.ACCEPTED, now);
        }
    }

    @Transactional
    public void unknown(UUID deliveryId) {
        Delivery delivery = getLockedDelivery(deliveryId);
        if (delivery.status() == DeliveryStatus.PROCESSING) {
            markUnknown(delivery, getAttempt(delivery), Instant.now());
        }
    }

    @Transactional
    public void rateLimited(UUID deliveryId, int attemptNumber) {
        Delivery delivery = getLockedDelivery(deliveryId);
        if (isInFlight(delivery) && delivery.attemptCount() == attemptNumber) {
            Instant now = Instant.now();
            getAttempt(delivery).markRateLimited(now);
            delivery.changeStatus(DeliveryStatus.PENDING, now);
        }
    }

    private Delivery getLockedDelivery(UUID deliveryId) {
        return deliveries.findForUpdate(deliveryId)
                .orElseThrow(() -> new IllegalArgumentException("Job refers to an unknown delivery"));
    }

    private DeliveryAttempt getAttempt(Delivery delivery) {
        return attempts.findByDeliveryIdAndAttemptNumber(delivery.id(), delivery.attemptCount()).orElseThrow();
    }

    private static boolean isInFlight(Delivery delivery) {
        return delivery.status() == DeliveryStatus.PROCESSING || delivery.status() == DeliveryStatus.UNKNOWN;
    }

    private static void markUnknown(Delivery delivery, DeliveryAttempt attempt, Instant now) {
        delivery.changeStatus(DeliveryStatus.UNKNOWN, now);
        attempt.markUnknown(now);
    }

    public record ProviderCall(String providerId, UUID idempotencyKey, int attemptNumber, boolean reconcile) {
    }
}

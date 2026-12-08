package az.notification.delivery;

import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "notification_attempts")
public class DeliveryAttempt {
    @Id
    private UUID id;
    private UUID deliveryId;
    private int attemptNumber;
    private String providerId;
    private UUID requestIdempotencyKey;
    private String providerMessageId;
    @Enumerated(EnumType.STRING)
    private AttemptStatus status;
    private Instant createdAt;
    private Instant updatedAt;

    protected DeliveryAttempt() {
    }

    UUID id() {
        return id;
    }

    UUID deliveryId() {
        return deliveryId;
    }

    int attemptNumber() {
        return attemptNumber;
    }

    DeliveryAttempt(Delivery delivery, String providerId, Instant now) {
        id = UUID.randomUUID();
        deliveryId = delivery.id();
        attemptNumber = delivery.attemptCount();
        this.providerId = providerId;
        requestIdempotencyKey = delivery.id();
        status = AttemptStatus.PROCESSING;
        createdAt = now;
        updatedAt = now;
    }

    String providerId() {
        return providerId;
    }

    UUID requestIdempotencyKey() {
        return requestIdempotencyKey;
    }

    void markUnknown(Instant now) {
        status = AttemptStatus.UNKNOWN;
        updatedAt = now;
    }

    void markAccepted(String providerMessageId, Instant now) {
        this.providerMessageId = providerMessageId;
        status = AttemptStatus.ACCEPTED;
        updatedAt = now;
    }

    void markRateLimited(Instant now) {
        status = AttemptStatus.RATE_LIMITED;
        updatedAt = now;
    }

    void markRejected(Instant now) {
        status = AttemptStatus.REJECTED;
        updatedAt = now;
    }

    boolean needsReconciliation() {
        return status == AttemptStatus.PROCESSING || status == AttemptStatus.UNKNOWN;
    }

    void markNotAccepted(Instant now) {
        status = AttemptStatus.NOT_ACCEPTED;
        updatedAt = now;
    }

    private enum AttemptStatus {
        PROCESSING, UNKNOWN, ACCEPTED, RATE_LIMITED, REJECTED, NOT_ACCEPTED
    }
}

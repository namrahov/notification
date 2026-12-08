package az.notification.delivery;

import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

@Entity
@Table(name = "notification_deliveries")
public class Delivery {
    @Id
    private UUID id;
    private UUID eventId;
    private long userId;
    @Enumerated(EnumType.STRING)
    private Channel channel;
    @Enumerated(EnumType.STRING)
    private NotificationType notificationType;
    @Enumerated(EnumType.STRING)
    private DeliveryStatus status;
    private int attemptCount;
    private String activeProviderId;
    private Instant createdAt;
    private Instant updatedAt;
    private Instant nextAttemptAt;
    private int retryCount;
    private UUID dispatchToken;
    private Instant dispatchAfter;
    @Enumerated(EnumType.STRING)
    private DeliveryFailure failureReason;

    protected Delivery() {
    }

    UUID id() {
        return id;
    }

    Channel channel() {
        return channel;
    }

    NotificationType notificationType() {
        return notificationType;
    }

    DeliveryStatus status() {
        return status;
    }

    int attemptCount() {
        return attemptCount;
    }

    String activeProviderId() {
        return activeProviderId;
    }

    void selectProvider(String providerId) {
        activeProviderId = providerId;
    }

    Instant createdAt() {
        return createdAt;
    }

    int retryCount() {
        return retryCount;
    }

    boolean matches(DeliveryJob job) {
        return Objects.equals(dispatchToken, job.dispatchToken());
    }

    void startAttempt(Instant now) {
        attemptCount++;
        changeStatus(DeliveryStatus.PROCESSING, now);
    }

    void changeStatus(DeliveryStatus status, Instant now) {
        this.status = status;
        updatedAt = now;
        nextAttemptAt = null;
        dispatchAfter = null;
        failureReason = null;
    }

    void scheduleRetry(Instant now, Instant due, DeliveryFailure failure) {
        changeStatus(DeliveryStatus.RETRY_PENDING, now);
        retryCount++;
        nextAttemptAt = due;
        dispatchAfter = due;
        dispatchToken = UUID.randomUUID();
        failureReason = failure;
    }

    void fail(Instant now, DeliveryFailure failure) {
        changeStatus(DeliveryStatus.FAILED, now);
        dispatchAfter = now;
        dispatchToken = UUID.randomUUID();
        failureReason = failure;
    }
}

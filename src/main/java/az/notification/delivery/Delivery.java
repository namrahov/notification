package az.notification.delivery;

import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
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
    private Instant updatedAt;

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

    void startAttempt(Instant now) {
        attemptCount++;
        changeStatus(DeliveryStatus.PROCESSING, now);
    }

    void changeStatus(DeliveryStatus status, Instant now) {
        this.status = status;
        updatedAt = now;
    }
}

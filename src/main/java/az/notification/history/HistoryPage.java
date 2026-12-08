package az.notification.history;

import az.notification.delivery.Channel;
import az.notification.delivery.DeliveryStatus;
import az.notification.delivery.NotificationType;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record HistoryPage(List<Entry> items, String nextCursor) {
    public record Entry(UUID deliveryId, Long orderId, Channel channel, NotificationType notificationType,
                        DeliveryStatus status, Instant createdAt, Instant updatedAt) {
    }
}

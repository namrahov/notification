package az.notification.delivery;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

@Service
public class DeliveryPlanning {
    private final JdbcClient jdbc;
    private final DeliveryRepository deliveries;

    public DeliveryPlanning(JdbcClient jdbc, DeliveryRepository deliveries) {
        this.jdbc = jdbc;
        this.deliveries = deliveries;
    }

    @Transactional
    public List<Job> plan(UUID eventId, long orderId, long userId) {
        jdbc.sql("""
                INSERT INTO notification_deliveries
                    (id, event_id, order_id, user_id, channel, notification_type, status)
                SELECT job.id, :eventId, :orderId, :userId, job.channel, 'ORDER_CREATED',
                       CASE WHEN pref.enabled = FALSE THEN 'SUPPRESSED' ELSE 'PENDING' END
                FROM (VALUES (:pushId, 'PUSH'), (:emailId, 'EMAIL'), (:smsId, 'SMS')) AS job(id, channel)
                LEFT JOIN notification_preferences pref
                    ON pref.user_id = :userId AND pref.notification_type = 'ORDER_CREATED'
                    AND pref.channel = job.channel
                ORDER BY job.channel
                ON CONFLICT (event_id, user_id, channel) DO NOTHING
                """)
                .param("eventId", eventId)
                .param("orderId", orderId)
                .param("userId", userId)
                .param("pushId", UUID.randomUUID())
                .param("emailId", UUID.randomUUID())
                .param("smsId", UUID.randomUUID())
                .update();

        return jobs(eventId, userId, NotificationType.ORDER_CREATED);
    }

    @Transactional
    public List<Job> planSms(UUID eventId, long userId, NotificationType type) {
        jdbc.sql("""
                INSERT INTO notification_deliveries
                    (id, event_id, user_id, channel, notification_type, status)
                VALUES (:id, :eventId, :userId, 'SMS', :type,
                    CASE WHEN COALESCE((
                        SELECT enabled FROM notification_preferences
                        WHERE user_id = :userId AND notification_type = :type AND channel = 'SMS'
                    ), :defaultEnabled) THEN 'PENDING' ELSE 'SUPPRESSED' END)
                ON CONFLICT (event_id, user_id, channel) DO NOTHING
                """)
                .param("id", UUID.randomUUID())
                .param("eventId", eventId)
                .param("userId", userId)
                .param("type", type.name())
                .param("defaultEnabled", type != NotificationType.MARKETING)
                .update();

        return jobs(eventId, userId, type);
    }

    private List<Job> jobs(UUID eventId, long userId, NotificationType type) {
        return deliveries.findAllByEventIdAndUserIdAndNotificationTypeAndStatusNot(
                        eventId, userId, type, DeliveryStatus.SUPPRESSED)
                .stream()
                .map(delivery -> new Job(delivery.id(), delivery.channel(), delivery.notificationType()))
                .toList();
    }

    public record Job(UUID deliveryId, Channel channel, NotificationType notificationType) {
    }
}

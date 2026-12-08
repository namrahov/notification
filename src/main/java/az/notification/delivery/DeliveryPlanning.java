package az.notification.delivery;

import az.notification.preference.PreferenceCache;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

@Service
public class DeliveryPlanning {
    private final JdbcClient jdbc;
    private final DeliveryRepository deliveries;
    private final PreferenceCache preferences;

    public DeliveryPlanning(JdbcClient jdbc, DeliveryRepository deliveries, PreferenceCache preferences) {
        this.jdbc = jdbc;
        this.deliveries = deliveries;
        this.preferences = preferences;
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
        var key = new PreferenceCache.Key(userId, type.name(), Channel.SMS.name());
        var cached = preferences.read(key).orElse(null);
        // Verify the cache revision in the same PostgreSQL statement that makes the routing decision.
        var effective = jdbc.sql("""
                WITH preference AS MATERIALIZED (
                    SELECT revision, CASE WHEN revision = :cachedRevision THEN :cachedEnabled ELSE enabled END AS enabled
                        FROM notification_preferences
                        WHERE user_id = :userId AND notification_type = :type AND channel = 'SMS'
                ), planned AS (
                    INSERT INTO notification_deliveries (id, event_id, user_id, channel, notification_type, status)
                    VALUES (:id, :eventId, :userId, 'SMS', :type,
                        CASE WHEN COALESCE((SELECT enabled FROM preference), :defaultEnabled)
                            THEN 'PENDING' ELSE 'SUPPRESSED' END)
                    ON CONFLICT (event_id, user_id, channel) DO NOTHING
                )
                SELECT revision, enabled FROM preference
                """)
                .param("id", UUID.randomUUID())
                .param("eventId", eventId)
                .param("userId", userId)
                .param("type", type.name())
                .param("cachedRevision", cached == null ? -1L : cached.revision())
                .param("cachedEnabled", cached != null && cached.enabled())
                .param("defaultEnabled", type != NotificationType.MARKETING)
                .query((row, index) -> new PreferenceCache.Snapshot(row.getLong("revision"), row.getBoolean("enabled")))
                .optional();
        effective.filter(snapshot -> !snapshot.equals(cached))
                .ifPresent(snapshot -> preferences.rememberAfterCommit(key, snapshot));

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

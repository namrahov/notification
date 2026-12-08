package az.notification.delivery;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

@Repository
class DeliveryDispatchStore {
    private static final int BATCH_SIZE = 100;

    private final JdbcClient jdbc;

    DeliveryDispatchStore(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    List<Dispatch> claimDue() {
        return jdbc.sql("""
                WITH due AS (
                    SELECT id FROM notification_deliveries WHERE dispatch_after <= CURRENT_TIMESTAMP
                    ORDER BY dispatch_after, id LIMIT :batchSize FOR UPDATE SKIP LOCKED
                )
                UPDATE notification_deliveries d SET dispatch_after = CURRENT_TIMESTAMP + INTERVAL '45 seconds'
                FROM due WHERE d.id = due.id
                RETURNING d.id, d.dispatch_token, d.channel, d.notification_type, d.status, d.attempt_count, d.failure_reason
                """).param("batchSize", BATCH_SIZE)
                .query((row, index) -> new Dispatch(
                        new DeliveryJob(row.getObject("id", UUID.class), row.getObject("dispatch_token", UUID.class)),
                        Channel.valueOf(row.getString("channel")), NotificationType.valueOf(row.getString("notification_type")),
                        DeliveryStatus.valueOf(row.getString("status")), row.getInt("attempt_count"),
                        DeliveryFailure.valueOf(row.getString("failure_reason"))))
                .list();
    }

    void markPublished(DeliveryJob job) {
        jdbc.sql("""
                UPDATE notification_deliveries SET dispatch_after = NULL WHERE id = :id AND dispatch_token = :token
                """).param("id", job.deliveryId()).param("token", job.dispatchToken()).update();
    }

    record Dispatch(DeliveryJob job, Channel channel, NotificationType type, DeliveryStatus status,
                    int attempts, DeliveryFailure failure) {
        boolean deadLetter() {
            return status == DeliveryStatus.FAILED;
        }
    }
}

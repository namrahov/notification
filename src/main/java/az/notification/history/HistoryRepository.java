package az.notification.history;

import az.notification.delivery.Channel;
import az.notification.delivery.DeliveryStatus;
import az.notification.delivery.NotificationType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

@Repository
class HistoryRepository {
    private final JdbcClient jdbc;

    HistoryRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    List<HistoryPage.Entry> list(long userId, Instant from, Instant to, HistoryCursor cursor, int limit) {
        String query = """
                SELECT delivery_id, order_id, channel, notification_type, status, created_at, updated_at
                FROM notification_history
                WHERE user_id = :userId AND created_at >= :from AND created_at < :to
                """;
        if (cursor != null) {
            query += " AND (created_at, delivery_id) < (:cursorAt, :cursorId)\n";
        }
        var statement = jdbc.sql(query + " ORDER BY created_at DESC, delivery_id DESC LIMIT :limit")
                .param("userId", userId)
                .param("from", from.atOffset(ZoneOffset.UTC))
                .param("to", to.atOffset(ZoneOffset.UTC))
                .param("limit", limit);
        if (cursor != null) {
            statement.param("cursorAt", cursor.createdAt().atOffset(ZoneOffset.UTC))
                    .param("cursorId", cursor.deliveryId());
        }
        return statement.query((row, index) -> new HistoryPage.Entry(
                row.getObject("delivery_id", UUID.class), row.getObject("order_id", Long.class),
                Channel.valueOf(row.getString("channel")), NotificationType.valueOf(row.getString("notification_type")),
                DeliveryStatus.valueOf(row.getString("status")),
                row.getObject("created_at", OffsetDateTime.class).toInstant(),
                row.getObject("updated_at", OffsetDateTime.class).toInstant())).list();
    }

    boolean tryMaintenanceLock() {
        return jdbc.sql("SELECT pg_try_advisory_xact_lock(hashtext('notification_history_maintenance'))")
                .query(Boolean.class).single();
    }

    void ensurePartition(LocalDate day) {
        jdbc.sql("SELECT notification_history_ensure_partition(:day)").param("day", day).query().rowSet();
    }

    List<LocalDate> unpartitionedDays() {
        return jdbc.sql("""
                SELECT DISTINCT (created_at AT TIME ZONE 'UTC')::date AS day
                FROM notification_history_default ORDER BY day LIMIT 16
                """).query(LocalDate.class).list();
    }

    List<LocalDate> archiveCandidates(LocalDate cutoff) {
        return jdbc.sql("""
                SELECT partition_day FROM notification_history_partition_days
                WHERE partition_day < :cutoff AND NOT archived ORDER BY partition_day LIMIT 16
                """).param("cutoff", cutoff).query(LocalDate.class).list();
    }

    void archivePartition(LocalDate day) {
        jdbc.sql("SELECT notification_history_archive_partition(:day)").param("day", day).query().rowSet();
    }
}

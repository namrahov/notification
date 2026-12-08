package az.notification.preference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
class PreferenceInvalidator {
    private static final Logger log = LoggerFactory.getLogger(PreferenceInvalidator.class);

    private final JdbcClient jdbc;
    private final PreferenceCache preferences;

    PreferenceInvalidator(JdbcClient jdbc, PreferenceCache preferences) {
        this.jdbc = jdbc;
        this.preferences = preferences;
    }

    @Scheduled(scheduler = "preferenceInvalidationScheduler",
            fixedDelayString = "${notification.preference-cache.poll-interval-ms:500}")
    void invalidateDue() {
        for (var item : claimDue()) {
            try {
                preferences.invalidate(item.key(), item.revision());
            } catch (DataAccessException unavailable) {
                log.debug("Preference invalidation will retry when the outbox lease expires", unavailable);
                return;
            }
            jdbc.sql("DELETE FROM notification_preference_invalidations WHERE revision = :revision")
                    .param("revision", item.revision()).update();
        }
    }

    private List<Invalidation> claimDue() {
        return jdbc.sql("""
                WITH due AS (
                    SELECT revision FROM notification_preference_invalidations WHERE available_at <= CURRENT_TIMESTAMP
                    ORDER BY available_at, revision LIMIT 25 FOR UPDATE SKIP LOCKED
                )
                UPDATE notification_preference_invalidations i
                SET available_at = CURRENT_TIMESTAMP + INTERVAL '30 seconds'
                FROM due WHERE i.revision = due.revision
                RETURNING i.revision, i.user_id, i.notification_type, i.channel
                """).query((row, index) -> new Invalidation(row.getLong("revision"),
                        new PreferenceCache.Key(row.getLong("user_id"), row.getString("notification_type"), row.getString("channel"))))
                .list();
    }

    private record Invalidation(long revision, PreferenceCache.Key key) {
    }
}

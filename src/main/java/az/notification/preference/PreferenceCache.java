package az.notification.preference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataRetrievalFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

@Component
public class PreferenceCache {
    private static final Logger log = LoggerFactory.getLogger(PreferenceCache.class);
    private static final String TTL_MILLIS = Long.toString(Duration.ofMinutes(10).toMillis());
    private static final RedisScript<Long> STORE =
            RedisScript.of(new ClassPathResource("redis/notification-preference-cache.lua"), Long.class);

    private final StringRedisTemplate redis;

    public PreferenceCache(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public Optional<Snapshot> read(Key key) {
        try {
            var fields = redis.opsForHash().multiGet(key.redisKey(), List.of("revision", "enabled"));
            if (fields != null && fields.get(0) instanceof String revision && fields.get(1) instanceof String enabled
                    && (enabled.equals("1") || enabled.equals("0"))) {
                return Optional.of(new Snapshot(Long.parseLong(revision), enabled.equals("1")));
            }
        } catch (DataAccessException | NumberFormatException unavailable) {
            log.debug("Preference cache did not provide a usable entry; reading PostgreSQL", unavailable);
        }
        return Optional.empty();
    }

    public void rememberAfterCommit(Key key, Snapshot snapshot) {
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                try {
                    write(key, snapshot.revision(), snapshot.enabled() ? "1" : "0");
                } catch (DataAccessException unavailable) {
                    log.debug("Could not populate the preference cache", unavailable);
                }
            }
        });
    }

    void invalidate(Key key, long revision) {
        write(key, revision, "");
    }

    private void write(Key key, long revision, String enabled) {
        if (redis.execute(STORE, List.of(key.redisKey()), Long.toString(revision), enabled, TTL_MILLIS) == null) {
            throw new DataRetrievalFailureException("Redis did not confirm the preference cache operation");
        }
    }

    public record Key(long userId, String type, String channel) {
        private String redisKey() {
            return "notification:preference:" + userId + ":" + type + ":" + channel;
        }
    }

    public record Snapshot(long revision, boolean enabled) {
    }
}

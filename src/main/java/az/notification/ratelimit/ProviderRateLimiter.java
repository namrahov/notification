package az.notification.ratelimit;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;

@Component
public class ProviderRateLimiter {
    private static final RedisScript<Long> TOKEN_BUCKET =
            RedisScript.of(new ClassPathResource("redis/provider-rate-limit.lua"), Long.class);

    private final StringRedisTemplate redis;
    private final RateLimitProperties properties;
    private final MeterRegistry metrics;

    public ProviderRateLimiter(StringRedisTemplate redis, RateLimitProperties properties, MeterRegistry metrics) {
        this.redis = redis;
        this.properties = properties;
        this.metrics = metrics;
    }

    public void requirePermit(String providerId) {
        long wait = execute(providerId, 0);
        if (wait > 0) {
            metrics.counter("notification.provider.quota.denied", "provider", providerId).increment();
            throw new RateLimitDeferredException(wait);
        }
    }

    public long defer(String providerId, Duration retryAfter) {
        long wait = execute(providerId, Math.max(1, retryAfter.toMillis()));
        metrics.counter("notification.provider.rate.limited", "provider", providerId).increment();
        return wait;
    }

    private long execute(String providerId, long cooldownMillis) {
        RateLimitProperties.Quota quota = properties.providers().get(providerId);
        if (quota == null) {
            throw new IllegalStateException("Missing rate limit for provider " + providerId);
        }
        Long wait = redis.execute(TOKEN_BUCKET, List.of("notification:provider-quota:" + providerId),
                Integer.toString(quota.requestsPerSecond()), Integer.toString(quota.burstCapacity()),
                Long.toString(cooldownMillis));
        if (wait == null) {
            throw new IllegalStateException("Redis returned no rate-limit decision");
        }
        return wait;
    }
}

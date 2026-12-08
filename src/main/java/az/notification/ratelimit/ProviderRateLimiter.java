package az.notification.ratelimit;

import az.notification.delivery.NotificationType;
import az.notification.ratelimit.RateLimitProperties.Quota;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static az.notification.provider.ProviderRoutes.SMS_BACKUP;
import static az.notification.provider.ProviderRoutes.SMS_PRIMARY;

@Component
public class ProviderRateLimiter {
    private static final RedisScript<Long> TOKEN_BUCKET =
            RedisScript.of(new ClassPathResource("redis/provider-rate-limit.lua"), Long.class);

    private final StringRedisTemplate redis;
    private final RateLimitProperties properties;
    private final MeterRegistry metrics;
    private final Map<String, SmsBudget> smsBudgets;

    public ProviderRateLimiter(StringRedisTemplate redis, RateLimitProperties properties, MeterRegistry metrics) {
        this.redis = redis;
        this.properties = properties;
        this.metrics = metrics;
        var budgets = new HashMap<String, SmsBudget>();
        for (String id : List.of(SMS_PRIMARY, SMS_BACKUP)) {
            Quota total = properties.providers().get(id);
            if (total != null) {
                budgets.put(id, smsBudget(total, properties.smsOtpSharePercent()));
            }
        }
        smsBudgets = Map.copyOf(budgets);
    }

    public void requirePermit(String providerId, NotificationType type) {
        long wait = execute(providerId, type, 0);
        if (wait > 0) {
            metrics.counter("notification.provider.quota.denied", "provider", providerId).increment();
            throw new RateLimitDeferredException(wait);
        }
    }

    public long defer(String providerId, Duration retryAfter) {
        long wait = execute(providerId, NotificationType.ORDER_CREATED, Math.max(1, retryAfter.toMillis()));
        metrics.counter("notification.provider.rate.limited", "provider", providerId).increment();
        return wait;
    }

    private long execute(String providerId, NotificationType type, long cooldownMillis) {
        SmsBudget sms = smsBudgets.get(providerId);
        boolean otp = sms != null && type == NotificationType.OTP;
        Quota quota = sms == null ? properties.providers().get(providerId) : sms.forLane(otp);
        if (quota == null) {
            throw new IllegalStateException("Missing rate limit for provider " + providerId);
        }
        Long wait = redis.execute(TOKEN_BUCKET, List.of("notification:provider-quota:" + providerId),
                Integer.toString(quota.requestsPerSecond()), Integer.toString(quota.burstCapacity()),
                Long.toString(cooldownMillis), otp ? "otp:" : "",
                Long.toString(sms == null ? bucketTtl(quota) : sms.ttl()));
        if (wait == null) {
            throw new IllegalStateException("Redis returned no rate-limit decision");
        }
        return wait;
    }

    private static int reserved(int total, int percent) {
        return (int) Math.clamp((long) total * percent / 100, 1, total - 1);
    }

    private static SmsBudget smsBudget(Quota total, int share) {
        var otp = new Quota(reserved(total.requestsPerSecond(), share), reserved(total.burstCapacity(), share));
        var standard = new Quota(total.requestsPerSecond() - otp.requestsPerSecond(),
                total.burstCapacity() - otp.burstCapacity());
        return new SmsBudget(otp, standard, Math.max(bucketTtl(otp), bucketTtl(standard)));
    }

    private static long bucketTtl(Quota quota) {
        return Math.max(1000, Math.ceilDiv(quota.burstCapacity() * 1000L, quota.requestsPerSecond()));
    }

    private record SmsBudget(Quota otp, Quota standard, long ttl) {
        Quota forLane(boolean otpLane) {
            return otpLane ? otp : standard;
        }
    }
}

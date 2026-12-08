package az.notification.ratelimit;

import az.notification.delivery.NotificationType;
import az.notification.ratelimit.RateLimitProperties.Quota;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;

import static az.notification.ratelimit.RateLimitProperties.SMS_PROVIDER;

@Component
public class ProviderRateLimiter {
    private static final RedisScript<Long> TOKEN_BUCKET =
            RedisScript.of(new ClassPathResource("redis/provider-rate-limit.lua"), Long.class);

    private final StringRedisTemplate redis;
    private final RateLimitProperties properties;
    private final MeterRegistry metrics;
    private final Quota smsOtp;
    private final Quota smsStandard;
    private final long smsBucketTtl;

    public ProviderRateLimiter(StringRedisTemplate redis, RateLimitProperties properties, MeterRegistry metrics) {
        this.redis = redis;
        this.properties = properties;
        this.metrics = metrics;
        Quota sms = properties.providers().get(SMS_PROVIDER);
        int share = properties.smsOtpSharePercent();
        smsOtp = new Quota(reserved(sms.requestsPerSecond(), share), reserved(sms.burstCapacity(), share));
        smsStandard = new Quota(sms.requestsPerSecond() - smsOtp.requestsPerSecond(),
                sms.burstCapacity() - smsOtp.burstCapacity());
        smsBucketTtl = Math.max(bucketTtl(smsOtp), bucketTtl(smsStandard));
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
        boolean sms = SMS_PROVIDER.equals(providerId);
        boolean otp = sms && type == NotificationType.OTP;
        Quota quota = sms ? (otp ? smsOtp : smsStandard) : properties.providers().get(providerId);
        if (quota == null) {
            throw new IllegalStateException("Missing rate limit for provider " + providerId);
        }
        Long wait = redis.execute(TOKEN_BUCKET, List.of("notification:provider-quota:" + providerId),
                Integer.toString(quota.requestsPerSecond()), Integer.toString(quota.burstCapacity()),
                Long.toString(cooldownMillis), otp ? "otp:" : "",
                Long.toString(sms ? smsBucketTtl : bucketTtl(quota)));
        if (wait == null) {
            throw new IllegalStateException("Redis returned no rate-limit decision");
        }
        return wait;
    }

    private static int reserved(int total, int percent) {
        return (int) Math.clamp((long) total * percent / 100, 1, total - 1);
    }

    private static long bucketTtl(Quota quota) {
        return Math.max(1000, Math.ceilDiv(quota.burstCapacity() * 1000L, quota.requestsPerSecond()));
    }
}

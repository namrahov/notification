package az.notification.ratelimit;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.util.Map;

@Validated
@ConfigurationProperties("notification.rate-limits")
public record RateLimitProperties(@NotEmpty Map<String, @Valid Quota> providers) {
    public record Quota(@Positive int requestsPerSecond, @Positive int burstCapacity) {
    }
}

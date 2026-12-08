package az.notification.delivery;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties("notification.retry")
public record RetryProperties(@Positive int maxAttempts, @Positive int maxAgeMs, @Positive int baseDelayMs,
                              @Positive int maxDelayMs, @Positive int circuitOpenMs,
                              @Positive int circuitMinimumCalls) {
    @AssertTrue(message = "retry max-delay-ms must be at least base-delay-ms")
    public boolean isDelayRangeValid() {
        return maxDelayMs >= baseDelayMs;
    }
}

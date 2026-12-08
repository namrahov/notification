package az.notification.ratelimit;

import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.util.Map;

@Validated
@ConfigurationProperties("notification.rate-limits")
public record RateLimitProperties(@NotEmpty Map<String, @Valid Quota> providers,
                                  @Min(1) @Max(99) int smsOtpSharePercent) {
    public static final String SMS_PROVIDER = "simulated-sms";

    @AssertTrue(message = "SMS provider must have at least two requests per second and two burst tokens")
    public boolean isSmsBudgetSplittable() {
        Quota sms = providers == null ? null : providers.get(SMS_PROVIDER);
        return sms != null && sms.requestsPerSecond() >= 2 && sms.burstCapacity() >= 2;
    }

    public record Quota(@Positive int requestsPerSecond, @Positive int burstCapacity) {
    }
}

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

import static az.notification.provider.ProviderRoutes.SMS_BACKUP;
import static az.notification.provider.ProviderRoutes.SMS_PRIMARY;

@Validated
@ConfigurationProperties("notification.rate-limits")
public record RateLimitProperties(@NotEmpty Map<String, @Valid Quota> providers,
                                  @Min(1) @Max(99) int smsOtpSharePercent) {
    @AssertTrue(message = "SMS providers must each have at least two requests per second and two burst tokens")
    public boolean isSmsBudgetSplittable() {
        return providers != null && splittable(providers.get(SMS_PRIMARY)) && splittable(providers.get(SMS_BACKUP));
    }

    private static boolean splittable(Quota quota) {
        return quota != null && quota.requestsPerSecond() >= 2 && quota.burstCapacity() >= 2;
    }

    public record Quota(@Positive int requestsPerSecond, @Positive int burstCapacity) {
    }
}

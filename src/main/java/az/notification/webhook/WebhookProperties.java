package az.notification.webhook;

import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.util.Map;

@Validated
@ConfigurationProperties("notification.webhook")
public record WebhookProperties(Map<String, String> secrets, @Positive int maxClockSkewSeconds) {
    public WebhookProperties {
        secrets = secrets == null ? Map.of() : Map.copyOf(secrets);
    }

    @Override
    public String toString() {
        return "WebhookProperties[maxClockSkewSeconds=" + maxClockSkewSeconds + "]";
    }
}

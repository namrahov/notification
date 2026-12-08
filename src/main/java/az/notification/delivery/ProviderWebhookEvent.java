package az.notification.delivery;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

public record ProviderWebhookEvent(@NotBlank @Size(max = 255) @Pattern(regexp = "[^\\x00]+") String eventId,
                                   @NotBlank @Size(max = 255) @Pattern(regexp = "[^\\x00]+") String providerMessageId,
                                   @NotNull Type type) {
    public enum Type {
        ACCEPTED, DELIVERED, BOUNCED, COMPLAINED
    }
}

package az.notification.provider;

import java.util.Optional;

public final class ProviderRoutes {
    public static final String EMAIL_PRIMARY = "simulated-email";
    public static final String EMAIL_BACKUP = "simulated-email-backup";
    public static final String SMS_PRIMARY = "simulated-sms";
    public static final String SMS_BACKUP = "simulated-sms-backup";

    private ProviderRoutes() {
    }

    public static Optional<String> backupFor(String providerId) {
        return switch (providerId) {
            case EMAIL_PRIMARY -> Optional.of(EMAIL_BACKUP);
            case SMS_PRIMARY -> Optional.of(SMS_BACKUP);
            default -> Optional.empty();
        };
    }
}

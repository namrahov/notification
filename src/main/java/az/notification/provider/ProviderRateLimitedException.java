package az.notification.provider;

import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

public class ProviderRateLimitedException extends RuntimeException {
    private static final Duration DEFAULT_DELAY = Duration.ofSeconds(1);
    private final Duration retryAfter;

    public ProviderRateLimitedException(String retryAfterHeader) {
        super("Provider responded with HTTP 429");
        this.retryAfter = parseRetryAfter(retryAfterHeader);
    }

    public Duration retryAfter() {
        return retryAfter;
    }

    private static Duration parseRetryAfter(String header) {
        if (header == null || header.isBlank()) {
            return DEFAULT_DELAY;
        }
        String value = header.strip();
        try {
            return Duration.ofMillis(Math.multiplyExact(Math.max(0, Long.parseLong(value)), 1000));
        } catch (NumberFormatException | ArithmeticException e) {
            try {
                Instant deadline = ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
                Duration delay = Duration.between(Instant.now(), deadline);
                return delay.isNegative() ? Duration.ZERO : delay;
            } catch (DateTimeParseException invalidDate) {
                return DEFAULT_DELAY;
            }
        }
    }
}

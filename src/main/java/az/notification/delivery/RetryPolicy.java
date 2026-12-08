package az.notification.delivery;

import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ThreadLocalRandom;

@Component
public class RetryPolicy {
    private final RetryProperties settings;

    public RetryPolicy(RetryProperties settings) {
        this.settings = settings;
    }

    boolean attemptsExhausted(int attempts) {
        return attempts >= settings.maxAttempts();
    }

    Instant deadline(Instant createdAt) {
        return createdAt.plusMillis(settings.maxAgeMs());
    }

    Instant nextAttempt(Instant now, int previousRetries, Duration minimumDelay) {
        long maxJitter = Math.min(settings.maxDelayMs(), (long) settings.baseDelayMs() << Math.min(31, previousRetries));
        return now.plus(minimumDelay).plusMillis(ThreadLocalRandom.current().nextLong(maxJitter + 1));
    }
}

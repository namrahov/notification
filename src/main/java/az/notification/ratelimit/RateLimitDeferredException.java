package az.notification.ratelimit;

public class RateLimitDeferredException extends RuntimeException {
    private final long retryAfterMillis;

    public RateLimitDeferredException(long retryAfterMillis) {
        super("Provider quota is unavailable for " + retryAfterMillis + " ms");
        this.retryAfterMillis = retryAfterMillis;
    }

    public long retryAfterMillis() {
        return retryAfterMillis;
    }
}

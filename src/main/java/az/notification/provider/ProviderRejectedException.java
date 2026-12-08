package az.notification.provider;

/** A provider response that confirms the request was not accepted. */
public class ProviderRejectedException extends RuntimeException {
    private final boolean retryable;

    public ProviderRejectedException(boolean retryable) {
        super("Provider rejected the send request");
        this.retryable = retryable;
    }

    public boolean retryable() {
        return retryable;
    }
}

package az.notification.provider;

public class ProviderNonAcceptanceException extends RuntimeException {
    public ProviderNonAcceptanceException() {
        super("Provider confirmed that this request cannot be accepted");
    }
}

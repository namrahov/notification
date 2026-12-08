package az.notification.provider;

public sealed interface ProviderLookup {
    record Accepted(String messageId) implements ProviderLookup {
    }

    /** The provider guarantees that this request cannot be accepted later. */
    record NotAccepted() implements ProviderLookup {
    }

    record Unknown() implements ProviderLookup {
    }
}

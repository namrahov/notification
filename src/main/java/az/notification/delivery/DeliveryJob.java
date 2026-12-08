package az.notification.delivery;

import java.util.UUID;

public record DeliveryJob(UUID deliveryId, UUID dispatchToken) {
    public static DeliveryJob parse(String payload) {
        int separator = payload.indexOf(':');
        if (separator < 0) {
            return new DeliveryJob(UUID.fromString(payload), null);
        }
        return new DeliveryJob(UUID.fromString(payload.substring(0, separator)),
                UUID.fromString(payload.substring(separator + 1)));
    }

    public String encode() {
        return dispatchToken == null ? deliveryId.toString() : deliveryId + ":" + dispatchToken;
    }
}

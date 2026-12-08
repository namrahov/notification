package az.notification.history;

import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.Base64;
import java.util.UUID;

record HistoryCursor(Instant createdAt, UUID deliveryId) {
    static HistoryCursor decode(String value) {
        if (value.length() > 160) {
            throw new IllegalArgumentException("Invalid history cursor");
        }
        try {
            String decoded = new String(Base64.getUrlDecoder().decode(value), StandardCharsets.US_ASCII);
            String[] parts = decoded.split("\\|", -1);
            if (parts.length != 2) {
                throw new IllegalArgumentException("Cursor fields are missing");
            }
            return new HistoryCursor(Instant.parse(parts[0]), UUID.fromString(parts[1]));
        } catch (IllegalArgumentException | DateTimeException invalid) {
            throw new IllegalArgumentException("Invalid history cursor", invalid);
        }
    }

    String encode() {
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString((createdAt + "|" + deliveryId).getBytes(StandardCharsets.US_ASCII));
    }
}

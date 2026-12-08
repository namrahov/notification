package az.notification.webhook;

import org.springframework.stereotype.Component;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.regex.Pattern;

@Component
class WebhookSignatureVerifier {
    private static final String ALGORITHM = "HmacSHA256";
    private static final Pattern EPOCH_SECONDS = Pattern.compile("[0-9]{1,19}");

    private final WebhookProperties properties;

    WebhookSignatureVerifier(WebhookProperties properties) {
        this.properties = properties;
    }

    boolean matches(String providerId, String timestamp, String signature, byte[] body) {
        String secret = properties.secrets().get(providerId);
        if (secret == null || secret.isBlank() || timestamp == null || !EPOCH_SECONDS.matcher(timestamp).matches()
                || signature == null || signature.length() != 64) {
            return false;
        }
        try {
            long signedAt = Long.parseLong(timestamp);
            long now = Instant.now().getEpochSecond();
            int skew = properties.maxClockSkewSeconds();
            if (signedAt < now - skew || signedAt > now + skew) {
                return false;
            }
            byte[] provided = HexFormat.of().parseHex(signature);
            Mac mac = Mac.getInstance(ALGORITHM);
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), ALGORITHM));
            mac.update(providerId.getBytes(StandardCharsets.UTF_8));
            mac.update((byte) '.');
            mac.update(timestamp.getBytes(StandardCharsets.US_ASCII));
            mac.update((byte) '.');
            return MessageDigest.isEqual(mac.doFinal(body), provided);
        } catch (IllegalArgumentException malformed) {
            return false;
        } catch (GeneralSecurityException unavailable) {
            throw new IllegalStateException("Webhook signature algorithm unavailable", unavailable);
        }
    }
}

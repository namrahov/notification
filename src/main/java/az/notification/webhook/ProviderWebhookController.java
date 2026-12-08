package az.notification.webhook;

import az.notification.delivery.ProviderWebhookEvent;
import az.notification.delivery.ProviderWebhookService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Validator;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;

@RestController
public class ProviderWebhookController {
    private static final int MAX_BODY_BYTES = 16_384;

    private final ProviderWebhookService events;
    private final WebhookSignatureVerifier signatures;
    private final ObjectReader reader;
    private final Validator validator;

    ProviderWebhookController(ProviderWebhookService events, WebhookSignatureVerifier signatures,
                              JsonMapper json, Validator validator) {
        this.events = events;
        this.signatures = signatures;
        this.reader = json.readerFor(JsonNode.class).with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
                DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);
        this.validator = validator;
    }

    @PostMapping(path = "/webhooks/providers/{providerId}", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Void> receive(@PathVariable String providerId,
                                        @RequestHeader(value = "X-Webhook-Timestamp", required = false) String timestamp,
                                        @RequestHeader(value = "X-Webhook-Signature", required = false) String signature,
                                        HttpServletRequest request) throws IOException {
        byte[] body = request.getInputStream().readNBytes(MAX_BODY_BYTES + 1);
        if (body.length > MAX_BODY_BYTES) {
            return ResponseEntity.status(413).build();
        }
        if (providerId.length() > 40 || !signatures.matches(providerId, timestamp, signature, body)) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED).build();
        }

        ProviderWebhookEvent event = parse(body);
        if (event == null || !validator.validate(event).isEmpty()) {
            return ResponseEntity.badRequest().build();
        }

        return switch (events.receive(providerId, event)) {
            case ACKNOWLEDGED -> ResponseEntity.noContent().build();
            case EVENT_ID_CONFLICT -> ResponseEntity.status(HttpStatus.CONFLICT).build();
            case AWAITING_ATTEMPT -> ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .header(HttpHeaders.RETRY_AFTER, "5").build();
        };
    }

    private ProviderWebhookEvent parse(byte[] body) {
        try {
            JsonNode payload = reader.readValue(body);
            if (payload == null || !payload.isObject() || !payload.path("type").isString()) {
                return null;
            }
            return new ProviderWebhookEvent(stringField(payload, "eventId"), stringField(payload, "providerMessageId"),
                    ProviderWebhookEvent.Type.valueOf(payload.path("type").stringValue()));
        } catch (JacksonException | IllegalArgumentException malformed) {
            return null;
        }
    }

    private static String stringField(JsonNode payload, String name) {
        JsonNode field = payload.path(name);
        return field.isString() ? field.stringValue() : null;
    }
}

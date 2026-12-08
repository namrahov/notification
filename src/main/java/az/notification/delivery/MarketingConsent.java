package az.notification.delivery;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;
import java.util.function.Function;

@Component
public class MarketingConsent {
    private static final String PREFERENCE = """
            SELECT p.enabled FROM notification_deliveries d
            JOIN notification_preferences p ON p.user_id = d.user_id
                AND p.notification_type = d.notification_type AND p.channel = d.channel
            WHERE d.id = :id AND d.notification_type = 'MARKETING'
            """;

    private final JdbcClient jdbc;

    public MarketingConsent(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    boolean isEnabled(UUID deliveryId) {
        return enabled(deliveryId, PREFERENCE);
    }

    @Transactional
    public <T> T withLockedPreference(UUID deliveryId, Function<Boolean, T> operation) {
        // Preference updates and deletes wait until the simulated provider has received the request.
        return operation.apply(enabled(deliveryId, PREFERENCE + "FOR SHARE OF p"));
    }

    private boolean enabled(UUID deliveryId, String query) {
        return jdbc.sql(query).param("id", deliveryId).query(Boolean.class).optional().orElse(false);
    }
}

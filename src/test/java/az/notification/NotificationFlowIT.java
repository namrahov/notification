package az.notification;

import az.notification.delivery.Channel;
import az.notification.delivery.DeliveryPlanning;
import az.notification.delivery.DeliveryProcessing;
import az.notification.messaging.Topics;
import az.notification.provider.SimulatedProvider;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class NotificationFlowIT {
    @Container
    @ServiceConnection
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");

    @Container
    @ServiceConnection
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");

    @Autowired
    private KafkaTemplate<String, String> kafka;
    @Autowired
    private JdbcClient jdbc;
    @Autowired
    private DeliveryPlanning planning;
    @Autowired
    private DeliveryProcessing processing;
    @Autowired
    private SimulatedProvider provider;

    @Test
    void routesEnabledChannelsAndRetainsASuppressedDeliveryOnReplay() throws Exception {
        UUID eventId = UUID.randomUUID();
        jdbc.sql("""
                INSERT INTO notification_preferences (user_id, notification_type, channel, enabled)
                VALUES (101, 'ORDER_CREATED', 'SMS', FALSE)
                """).update();
        String event = """
                {"eventId":"%s","orderId":1,"userId":101}
                """.formatted(eventId);

        kafka.send(Topics.ORDER_CREATED, eventId.toString(), event).get(15, TimeUnit.SECONDS);
        kafka.send(Topics.ORDER_CREATED, eventId.toString(), event).get(15, TimeUnit.SECONDS);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            var statuses = jdbc.sql("""
                    SELECT channel || ':' || status FROM notification_deliveries
                    WHERE event_id = :eventId ORDER BY channel
                    """).param("eventId", eventId).query(String.class).list();
            assertThat(statuses).containsExactly("EMAIL:ACCEPTED", "PUSH:ACCEPTED", "SMS:SUPPRESSED");
            int attempts = jdbc.sql("""
                    SELECT COUNT(*) FROM notification_attempts a
                    JOIN notification_deliveries d ON d.id = a.delivery_id
                    WHERE d.event_id = :eventId AND a.status = 'ACCEPTED'
                    """).param("eventId", eventId).query(Integer.class).single();
            assertThat(attempts).isEqualTo(2);
        });
    }

    @Test
    void recoversAnAcceptancePersistedBeforeTheWorkerCrashed() throws Exception {
        UUID deliveryId = planning.plan(UUID.randomUUID(), 2, 102).stream()
                .filter(job -> job.channel() == Channel.EMAIL)
                .findFirst().orElseThrow().deliveryId();
        var call = processing.claim(deliveryId, Channel.EMAIL, "simulated-email").orElseThrow();
        String providerMessageId = provider.send(call.providerId(), call.idempotencyKey());
        assertThat(status(deliveryId)).isEqualTo("PROCESSING");

        kafka.send(Topics.EMAIL, deliveryId.toString(), deliveryId.toString()).get(15, TimeUnit.SECONDS);
        kafka.send(Topics.EMAIL, deliveryId.toString(), deliveryId.toString()).get(15, TimeUnit.SECONDS);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(status(deliveryId)).isEqualTo("ACCEPTED");
            assertThat(jdbc.sql("""
                    SELECT provider_message_id FROM notification_attempts WHERE delivery_id = :deliveryId
                    """).param("deliveryId", deliveryId).query(String.class).list()).containsExactly(providerMessageId);
            assertThat(jdbc.sql("""
                    SELECT COUNT(*) FROM simulated_provider_acceptances WHERE request_idempotency_key = :deliveryId
                    """).param("deliveryId", deliveryId).query(Integer.class).single()).isEqualTo(1);
        });
    }

    private String status(UUID deliveryId) {
        return jdbc.sql("SELECT status FROM notification_deliveries WHERE id = :deliveryId")
                .param("deliveryId", deliveryId).query(String.class).single();
    }
}

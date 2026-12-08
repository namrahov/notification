package az.notification;

import az.notification.delivery.Channel;
import az.notification.delivery.DeliveryPlanning;
import az.notification.delivery.DeliveryProcessing;
import az.notification.delivery.NotificationType;
import az.notification.messaging.Topics;
import az.notification.provider.ProviderRateLimitedException;
import az.notification.provider.SimulatedProvider;
import az.notification.ratelimit.ProviderRateLimiter;
import az.notification.ratelimit.RateLimitDeferredException;
import az.notification.ratelimit.RateLimitProperties;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static az.notification.ratelimit.RateLimitProperties.SMS_PROVIDER;
import static org.mockito.Mockito.doThrow;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class NotificationFlowIT {
    @Container
    @ServiceConnection
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");

    @Container
    @ServiceConnection
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");

    @Container
    @ServiceConnection(name = "redis")
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4.2").withExposedPorts(6379);

    @Autowired
    private KafkaTemplate<String, String> kafka;
    @Autowired
    private JdbcClient jdbc;
    @Autowired
    private DeliveryPlanning planning;
    @Autowired
    private DeliveryProcessing processing;
    @MockitoSpyBean
    private SimulatedProvider provider;
    @Autowired
    private StringRedisTemplate redis;
    @Autowired
    private MeterRegistry metrics;
    @Autowired
    private KafkaListenerEndpointRegistry listeners;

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
        var call = processing.claim(deliveryId, Channel.EMAIL, NotificationType.ORDER_CREATED, "simulated-email")
                .orElseThrow();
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

    @Test
    void concurrentWorkersShareOneBucketAndProviderCooldown() throws Exception {
        var policy = new RateLimitProperties(Map.of("shared", new RateLimitProperties.Quota(1, 5),
                "other", new RateLimitProperties.Quota(1, 1), SMS_PROVIDER, new RateLimitProperties.Quota(2, 2)), 50);
        var first = new ProviderRateLimiter(redis, policy, metrics);
        var second = new ProviderRateLimiter(redis, policy, metrics);
        var calls = new ArrayList<Callable<Boolean>>();
        for (int i = 0; i < 24; i++) {
            ProviderRateLimiter limiter = i % 2 == 0 ? first : second;
            calls.add(() -> {
                try {
                    limiter.requirePermit("shared", NotificationType.ORDER_CREATED);
                    return true;
                } catch (RateLimitDeferredException exhausted) {
                    return false;
                }
            });
        }
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            long started = System.nanoTime();
            int permits = 0;
            for (var result : executor.invokeAll(calls)) {
                if (result.get()) {
                    permits++;
                }
            }
            long elapsedSeconds = Duration.ofNanos(System.nanoTime() - started).toSeconds();
            assertThat(permits).isBetween(5, (int) (5 + elapsedSeconds));
        }
        first.defer("shared", Duration.ofSeconds(3));
        assertThat(second.defer("shared", Duration.ofMillis(100))).isGreaterThan(100);
        assertThatThrownBy(() -> second.requirePermit("shared", NotificationType.ORDER_CREATED))
                .isInstanceOf(RateLimitDeferredException.class);
        first.requirePermit("other", NotificationType.ORDER_CREATED);
    }

    @Test
    void kafkaRetries429AfterCooldownAndPersistsBothAttemptResults() throws Exception {
        UUID id = planning.plan(UUID.randomUUID(), 3, 103).stream()
                .filter(job -> job.channel() == Channel.SMS)
                .findFirst().orElseThrow().deliveryId();
        jdbc.sql("UPDATE notification_deliveries SET created_at = NOW() - INTERVAL '2 minutes' WHERE id = :id")
                .param("id", id).update();
        assertThat(metrics.get("notification.delivery.oldest.pending").tag("channel", "SMS").gauge().value())
                .isGreaterThanOrEqualTo(119);
        doThrow(new ProviderRateLimitedException("2")).doCallRealMethod().when(provider).send("simulated-sms", id);

        kafka.send(Topics.SMS, id.toString(), id.toString()).get(15, TimeUnit.SECONDS);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(status(id)).isEqualTo("ACCEPTED"));
        assertThat(jdbc.sql("""
                SELECT status FROM notification_attempts WHERE delivery_id = :id ORDER BY attempt_number
                """).param("id", id).query(String.class).list()).containsExactly("RATE_LIMITED", "ACCEPTED");
        assertThat(jdbc.sql("""
                SELECT MAX(created_at) - MIN(updated_at) >= INTERVAL '1.8 seconds'
                FROM notification_attempts WHERE delivery_id = :id
                """).param("id", id).query(Boolean.class).single()).isTrue();
    }

    @Test
    void otpCompletesWhileMarketingWorkWaitsInItsOwnTopic() throws Exception {
        jdbc.sql("""
                INSERT INTO notification_preferences (user_id, notification_type, channel, enabled)
                VALUES (104, 'MARKETING', 'SMS', TRUE)
                """).update();
        UUID marketing = UUID.randomUUID();
        UUID optedOut = UUID.randomUUID();
        UUID otp = UUID.randomUUID();
        var marketingWorker = listeners.getListenerContainer("notification-sms-marketing-worker");
        assertThat(marketingWorker).isNotNull();
        marketingWorker.pause();
        try {
            await().atMost(Duration.ofSeconds(15)).until(marketingWorker::isContainerPaused);
            requestSms(Topics.SMS_MARKETING_REQUESTED, marketing, 104);
            requestSms(Topics.SMS_MARKETING_REQUESTED, optedOut, 105);
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                assertThat(smsStatus(marketing)).isEqualTo("MARKETING:PENDING");
                assertThat(smsStatus(optedOut)).isEqualTo("MARKETING:SUPPRESSED");
            });

            requestSms(Topics.SMS_OTP_REQUESTED, otp, 104);
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                    assertThat(smsStatus(otp)).isEqualTo("OTP:ACCEPTED"));
            assertThat(smsStatus(marketing)).isEqualTo("MARKETING:PENDING");
        } finally {
            marketingWorker.resume();
        }
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(smsStatus(marketing)).isEqualTo("MARKETING:ACCEPTED"));
    }

    @Test
    void marketingAndOrderSmsShareCapacityWithoutUsingOtpReservation() {
        var policy = new RateLimitProperties(Map.of(SMS_PROVIDER, new RateLimitProperties.Quota(2, 2)), 50);
        var limiter = new ProviderRateLimiter(redis, policy, metrics);
        String providerBucket = "notification:provider-quota:" + SMS_PROVIDER;
        redis.delete(providerBucket);
        try {
            limiter.requirePermit(SMS_PROVIDER, NotificationType.MARKETING);
            assertThatThrownBy(() -> limiter.requirePermit(SMS_PROVIDER, NotificationType.ORDER_CREATED))
                    .isInstanceOf(RateLimitDeferredException.class);
            limiter.requirePermit(SMS_PROVIDER, NotificationType.OTP);

            limiter.defer(SMS_PROVIDER, Duration.ofSeconds(3));
            for (NotificationType type : NotificationType.values()) {
                assertThatThrownBy(() -> limiter.requirePermit(SMS_PROVIDER, type))
                        .isInstanceOf(RateLimitDeferredException.class);
            }
        } finally {
            redis.delete(providerBucket);
        }
    }

    private void requestSms(String topic, UUID eventId, long userId) throws Exception {
        String event = """
                {"eventId":"%s","userId":%d}
                """.formatted(eventId, userId);
        kafka.send(topic, eventId.toString(), event).get(15, TimeUnit.SECONDS);
    }

    private String smsStatus(UUID eventId) {
        return jdbc.sql("""
                SELECT notification_type || ':' || status FROM notification_deliveries
                WHERE event_id = :eventId AND channel = 'SMS'
                """).param("eventId", eventId).query(String.class).optional().orElse("");
    }
}

package az.notification;

import az.notification.delivery.Channel;
import az.notification.delivery.DeliveryFailure;
import az.notification.delivery.DeliveryJob;
import az.notification.delivery.DeliveryPlanning;
import az.notification.delivery.DeliveryProcessing;
import az.notification.delivery.NotificationType;
import az.notification.history.HistoryMaintenance;
import az.notification.history.HistoryPage;
import az.notification.messaging.Topics;
import az.notification.preference.PreferenceCache;
import az.notification.provider.ProviderLookup;
import az.notification.provider.ProviderNonAcceptanceException;
import az.notification.provider.ProviderRateLimitedException;
import az.notification.provider.ProviderRejectedException;
import az.notification.provider.SimulatedProvider;
import az.notification.ratelimit.ProviderRateLimiter;
import az.notification.ratelimit.RateLimitDeferredException;
import az.notification.ratelimit.RateLimitProperties;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static az.notification.provider.ProviderRoutes.EMAIL_BACKUP;
import static az.notification.provider.ProviderRoutes.EMAIL_PRIMARY;
import static az.notification.provider.ProviderRoutes.SMS_BACKUP;
import static az.notification.provider.ProviderRoutes.SMS_PRIMARY;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "notification.retry.max-attempts=2", "notification.retry.base-delay-ms=100",
        "notification.retry.max-delay-ms=500", "notification.retry.poll-interval-ms=100"
})
class NotificationFlowIT {
    private static final String TEST_WEBHOOK_SECRET = UUID.randomUUID().toString();

    @Container
    @ServiceConnection
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");

    @Container
    @ServiceConnection
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");

    @Container
    @ServiceConnection(name = "redis")
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4.2").withExposedPorts(6379);

    @DynamicPropertySource
    static void webhookSecrets(DynamicPropertyRegistry registry) {
        registry.add("notification.webhook.secrets.simulated-email", () -> TEST_WEBHOOK_SECRET);
        registry.add("notification.webhook.secrets.simulated-sms", () -> TEST_WEBHOOK_SECRET);
    }

    @LocalServerPort
    private int port;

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
    @MockitoSpyBean
    private StringRedisTemplate redis;
    @Autowired
    private PreferenceCache preferenceCache;
    @Autowired
    private MeterRegistry metrics;
    @Autowired
    private KafkaListenerEndpointRegistry listeners;
    @Autowired
    private PlatformTransactionManager transactions;
    @Autowired
    private HistoryMaintenance historyMaintenance;
    @Autowired
    private JsonMapper json;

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
        var call = processing.claim(new DeliveryJob(deliveryId, null), Channel.EMAIL, NotificationType.ORDER_CREATED, "simulated-email")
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
                    SELECT COUNT(*) FROM simulated_provider_requests
                    WHERE request_idempotency_key = :deliveryId AND outcome = 'ACCEPTED'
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
                "other", new RateLimitProperties.Quota(1, 1), SMS_PRIMARY, new RateLimitProperties.Quota(2, 2)), 50);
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
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(status(id)).isEqualTo("RETRY_PENDING"));
        assertThat(jdbc.sql("SELECT next_attempt_at IS NOT NULL FROM notification_deliveries WHERE id = :id")
                .param("id", id).query(Boolean.class).single()).isTrue();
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
    void marketingOptOutSuppressesAnSmsAlreadyQueuedInKafka() throws Exception {
        long userId = 110;
        setMarketingPreference(userId, true);
        UUID eventId = UUID.randomUUID();
        var marketingWorker = listeners.getListenerContainer("notification-sms-marketing-worker");
        assertThat(marketingWorker).isNotNull();
        marketingWorker.pause();
        try {
            await().atMost(Duration.ofSeconds(15)).until(marketingWorker::isContainerPaused);
            requestSms(Topics.SMS_MARKETING_REQUESTED, eventId, userId);
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                    assertThat(smsStatus(eventId)).isEqualTo("MARKETING:PENDING"));
            setMarketingPreference(userId, false);
        } finally {
            marketingWorker.resume();
        }

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(smsStatus(eventId)).isEqualTo("MARKETING:SUPPRESSED"));
        UUID id = jdbc.sql("SELECT id FROM notification_deliveries WHERE event_id = :eventId")
                .param("eventId", eventId).query(UUID.class).single();
        assertThat(attemptStatuses(id)).isEmpty();
        verify(provider, never()).send(SMS_PRIMARY, id);
        verify(provider, never()).send(SMS_BACKUP, id);
    }

    @Test
    void staleCachedOptInCannotAuthorizePlanningOrSendingAfterOptOut() throws Exception {
        long userId = 113;
        var key = marketingCacheKey(userId);
        setMarketingPreference(userId, true);
        UUID id = planMarketing(userId);
        var cachedOptIn = preferenceCache.read(key).orElseThrow();
        assertThat(cachedOptIn.enabled()).isTrue();

        new TransactionTemplate(transactions).executeWithoutResult(status -> {
            setMarketingPreference(userId, false);
            jdbc.sql("""
                    UPDATE notification_preference_invalidations SET available_at = CURRENT_TIMESTAMP + INTERVAL '1 minute'
                    WHERE user_id = :userId AND revision > :cachedRevision
                    """).param("userId", userId).param("cachedRevision", cachedOptIn.revision()).update();
        });
        assertThat(preferenceCache.read(key)).contains(cachedOptIn);

        kafka.send(Topics.SMS_MARKETING, id.toString(), id.toString()).get(15, TimeUnit.SECONDS);
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(status(id)).isEqualTo("SUPPRESSED"));
        verify(provider, never()).send(SMS_PRIMARY, id);

        assertThat(preferenceCache.read(key)).contains(cachedOptIn);
        assertThat(planning.planSms(UUID.randomUUID(), userId, NotificationType.MARKETING)).isEmpty();
        assertThat(preferenceCache.read(key)).hasValueSatisfying(snapshot -> {
            assertThat(snapshot.revision()).isGreaterThan(cachedOptIn.revision());
            assertThat(snapshot.enabled()).isFalse();
        });
    }

    @Test
    void deletionInvalidationSurvivesRedisFailureAndBlocksADelayedFill() {
        long userId = 114;
        var key = marketingCacheKey(userId);
        var redisKeys = List.of("notification:preference:" + userId + ":MARKETING:SMS");
        setMarketingPreference(userId, true);
        planMarketing(userId);
        var oldSnapshot = preferenceCache.read(key).orElseThrow();
        doThrow(new RedisConnectionFailureException("simulated invalidation failure")).when(redis)
                .execute(any(RedisScript.class), eq(redisKeys), anyString(), eq(""), anyString());
        long revision;
        try {
            revision = new TransactionTemplate(transactions).execute(status -> {
                jdbc.sql("DELETE FROM notification_preferences WHERE user_id = :id AND notification_type = 'MARKETING'")
                        .param("id", userId).update();
                return jdbc.sql("SELECT MAX(revision) FROM notification_preference_invalidations WHERE user_id = :id")
                        .param("id", userId).query(Long.class).single();
            });
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(jdbc.sql("""
                    SELECT available_at > CURRENT_TIMESTAMP FROM notification_preference_invalidations WHERE revision = :revision
                    """).param("revision", revision).query(Boolean.class).single()).isTrue());
            assertThat(preferenceCache.read(key)).contains(oldSnapshot);
        } finally {
            doCallRealMethod().when(redis)
                    .execute(any(RedisScript.class), eq(redisKeys), anyString(), eq(""), anyString());
        }

        jdbc.sql("UPDATE notification_preference_invalidations SET available_at = CURRENT_TIMESTAMP WHERE revision = :revision")
                .param("revision", revision).update();
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(jdbc.sql("""
                SELECT COUNT(*) FROM notification_preference_invalidations WHERE revision = :revision
                """).param("revision", revision).query(Integer.class).single()).isZero());
        new TransactionTemplate(transactions).executeWithoutResult(status -> preferenceCache.rememberAfterCommit(key, oldSnapshot));
        assertThat(preferenceCache.read(key)).isEmpty();
        assertThat(redis.opsForHash().get(redisKeys.getFirst(), "revision")).isEqualTo(Long.toString(revision));
    }

    @Test
    void redisReadFailureFallsBackToPostgres() {
        long userId = 115;
        setMarketingPreference(userId, true);
        doThrow(new RedisConnectionFailureException("simulated cache outage")).when(redis).opsForHash();
        try {
            assertThat(planning.planSms(UUID.randomUUID(), userId, NotificationType.MARKETING)).hasSize(1);
            setMarketingPreference(userId, false);
            assertThat(planning.planSms(UUID.randomUUID(), userId, NotificationType.MARKETING)).isEmpty();
        } finally {
            doCallRealMethod().when(redis).opsForHash();
        }
    }

    @Test
    void rolledBackPreferenceChangeLeavesTheCommittedCacheAndOutboxAlone() {
        long userId = 116;
        setMarketingPreference(userId, true);
        planMarketing(userId);
        var key = marketingCacheKey(userId);
        var committed = preferenceCache.read(key).orElseThrow();

        long rolledBackRevision = new TransactionTemplate(transactions).execute(status -> {
            setMarketingPreference(userId, false);
            long revision = jdbc.sql("SELECT revision FROM notification_preferences WHERE user_id = :id")
                    .param("id", userId).query(Long.class).single();
            status.setRollbackOnly();
            return revision;
        });

        assertThat(rolledBackRevision).isGreaterThan(committed.revision());
        assertThat(jdbc.sql("SELECT COUNT(*) FROM notification_preference_invalidations WHERE revision = :revision")
                .param("revision", rolledBackRevision).query(Integer.class).single()).isZero();
        assertThat(preferenceCache.read(key)).contains(committed);
        assertThat(planning.planSms(UUID.randomUUID(), userId, NotificationType.MARKETING)).hasSize(1);
    }

    @Test
    void optedOutMarketingCanStillReconcileAnAcceptanceThatAlreadyHappened() throws Exception {
        long userId = 111;
        setMarketingPreference(userId, true);
        UUID id = planMarketing(userId);
        var job = new DeliveryJob(id, null);
        var call = processing.claimMarketing(job, SMS_PRIMARY, true).orElseThrow();
        provider.send(call.providerId(), call.idempotencyKey());
        setMarketingPreference(userId, false);

        kafka.send(Topics.SMS_MARKETING, id.toString(), job.encode()).get(15, TimeUnit.SECONDS);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(status(id)).isEqualTo("ACCEPTED"));
        verify(provider).send(SMS_PRIMARY, id);
        assertThat(attemptStatuses(id)).containsExactly("ACCEPTED");
    }

    @Test
    void optOutUpdateWaitsWhileTheProviderHandoffHoldsTheConsentLock() throws Exception {
        long userId = 112;
        setMarketingPreference(userId, true);
        UUID id = planMarketing(userId);
        var providerEntered = new CountDownLatch(1);
        var releaseProvider = new CountDownLatch(1);
        doAnswer(invocation -> {
            providerEntered.countDown();
            if (!releaseProvider.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Test did not release the simulated provider");
            }
            return invocation.callRealMethod();
        }).when(provider).send(SMS_PRIMARY, id);

        kafka.send(Topics.SMS_MARKETING, id.toString(), id.toString()).get(15, TimeUnit.SECONDS);
        try {
            assertThat(providerEntered.await(15, TimeUnit.SECONDS)).isTrue();
            var transaction = new TransactionTemplate(transactions);
            assertThatThrownBy(() -> transaction.executeWithoutResult(ignored -> {
                jdbc.sql("SET LOCAL lock_timeout = '250ms'").update();
                setMarketingPreference(userId, false);
            })).rootCause().isInstanceOfSatisfying(SQLException.class,
                    cause -> assertThat(cause.getSQLState()).isEqualTo("55P03"));
        } finally {
            releaseProvider.countDown();
        }

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(status(id)).isEqualTo("ACCEPTED"));
        setMarketingPreference(userId, false);
    }

    @Test
    void marketingAndOrderSmsShareCapacityWithoutUsingOtpReservation() {
        var policy = new RateLimitProperties(Map.of(SMS_PRIMARY, new RateLimitProperties.Quota(2, 2)), 50);
        var limiter = new ProviderRateLimiter(redis, policy, metrics);
        String providerBucket = "notification:provider-quota:" + SMS_PRIMARY;
        redis.delete(providerBucket);
        try {
            limiter.requirePermit(SMS_PRIMARY, NotificationType.MARKETING);
            assertThatThrownBy(() -> limiter.requirePermit(SMS_PRIMARY, NotificationType.ORDER_CREATED))
                    .isInstanceOf(RateLimitDeferredException.class);
            limiter.requirePermit(SMS_PRIMARY, NotificationType.OTP);

            limiter.defer(SMS_PRIMARY, Duration.ofSeconds(3));
            for (NotificationType type : NotificationType.values()) {
                assertThatThrownBy(() -> limiter.requirePermit(SMS_PRIMARY, type))
                        .isInstanceOf(RateLimitDeferredException.class);
            }
        } finally {
            redis.delete(providerBucket);
        }
    }

    @Test
    void scheduledReconciliationFindsAnAcceptanceEvenWhenTheSendResponseWasLost() throws Exception {
        UUID id = planDelivery(Channel.EMAIL, 106);
        doAnswer(invocation -> {
            invocation.callRealMethod();
            throw new IllegalStateException("Lost reply after provider acceptance");
        }).when(provider).send("simulated-email", id);

        kafka.send(Topics.EMAIL, id.toString(), id.toString()).get(15, TimeUnit.SECONDS);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(status(id)).isEqualTo("ACCEPTED"));
        verify(provider).send("simulated-email", id);
        verify(provider, never()).send(EMAIL_BACKUP, id);
        assertThat(attemptStatuses(id)).containsExactly("ACCEPTED");
        assertThat(provider.confirmNonAcceptance(EMAIL_PRIMARY, id)).isInstanceOf(ProviderLookup.Accepted.class);
    }

    @Test
    void backupSendsOnlyAfterPrimaryConfirmsNonAcceptance() throws Exception {
        UUID id = planning.planSms(UUID.randomUUID(), 109, NotificationType.OTP).getFirst().deliveryId();
        doThrow(new IllegalStateException("Lost primary response")).doCallRealMethod().when(provider).send(SMS_PRIMARY, id);

        kafka.send(Topics.SMS_OTP, id.toString(), id.toString()).get(15, TimeUnit.SECONDS);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(jdbc.sql("""
                SELECT retry_count FROM notification_deliveries WHERE id = :id
                """).param("id", id).query(Integer.class).single()).isGreaterThanOrEqualTo(2));
        assertThat(attemptStatuses(id)).containsExactly("UNKNOWN");
        verify(provider).send(SMS_PRIMARY, id);
        verify(provider, never()).send(SMS_BACKUP, id);

        assertThat(provider.confirmNonAcceptance(SMS_PRIMARY, id)).isInstanceOf(ProviderLookup.NotAccepted.class);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(status(id)).isEqualTo("ACCEPTED"));
        assertThat(jdbc.sql("""
                SELECT provider_id || ':' || status FROM notification_attempts WHERE delivery_id = :id ORDER BY attempt_number
                """).param("id", id).query(String.class).list())
                .containsExactly(SMS_PRIMARY + ":NOT_ACCEPTED", SMS_BACKUP + ":ACCEPTED");
        verify(provider).send(SMS_BACKUP, id);
        assertThatThrownBy(() -> provider.send(SMS_PRIMARY, id)).isInstanceOf(ProviderNonAcceptanceException.class);
        assertThat(provider.findAcceptance(SMS_PRIMARY, id)).isInstanceOf(ProviderLookup.NotAccepted.class);
    }

    @Test
    void lateAcceptanceCancelsTheRetryForTheSameAttempt() {
        UUID id = planDelivery(Channel.EMAIL, 108);
        var job = new DeliveryJob(id, null);
        var call = processing.claim(job, Channel.EMAIL, NotificationType.ORDER_CREATED, "simulated-email").orElseThrow();
        processing.recordFailure(job, call.attemptNumber(), DeliveryFailure.OUTCOME_UNKNOWN, Duration.ofSeconds(10));
        assertThat(status(id)).isEqualTo("RETRY_PENDING");

        String providerMessageId = provider.send(call.providerId(), call.idempotencyKey());
        processing.accepted(job, call.attemptNumber(), providerMessageId);

        assertThat(status(id)).isEqualTo("ACCEPTED");
        assertThat(jdbc.sql("SELECT dispatch_after IS NULL FROM notification_deliveries WHERE id = :id")
                .param("id", id).query(Boolean.class).single()).isTrue();
    }

    @Test
    void exhaustedRetryBudgetPublishesATerminalDeliveryToTheDeadLetterTopic() throws Exception {
        UUID id = planDelivery(Channel.PUSH, 107);
        doThrow(new ProviderRejectedException(true)).when(provider).send("simulated-push", id);

        kafka.send(Topics.PUSH, id.toString(), id.toString()).get(15, TimeUnit.SECONDS);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(status(id)).isEqualTo("FAILED"));
        assertThat(attemptStatuses(id)).containsExactly("REJECTED", "REJECTED");
        var consumerProperties = Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "verification-" + id,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (var consumer = new KafkaConsumer<>(consumerProperties, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of(Topics.DEAD_LETTER));
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                var records = consumer.poll(Duration.ofMillis(300));
                assertThat(records).anySatisfy(record -> {
                    assertThat(record.key()).isEqualTo(id.toString());
                    assertThat(record.value()).contains("ATTEMPTS_EXHAUSTED");
                });
            });
        }
    }

    private UUID planDelivery(Channel channel, long userId) {
        return planning.plan(UUID.randomUUID(), userId, userId).stream()
                .filter(job -> job.channel() == channel).findFirst().orElseThrow().deliveryId();
    }

    @Test
    void historyPaginatesEqualTimestampsWithinTheCurrentUserAndPrunesOtherDays() throws Exception {
        long userId = 122;
        LocalDate day = LocalDate.now(ZoneOffset.UTC).minusDays(2);
        Instant timestamp = day.atTime(11, 0).toInstant(ZoneOffset.UTC);
        var deliveriesOnDay = List.of(planOtp(userId), planOtp(userId), planOtp(userId));
        for (UUID id : deliveriesOnDay) {
            setHistoryTimestamp(id, timestamp);
        }
        setHistoryTimestamp(planOtp(123), timestamp);
        setHistoryTimestamp(planOtp(userId), timestamp.minus(Duration.ofDays(1)));
        historyMaintenance.maintain();

        Instant from = day.atStartOfDay().toInstant(ZoneOffset.UTC);
        Instant to = from.plus(Duration.ofDays(1));
        var first = historyRequest(userId, from, to, 2, null);
        assertThat(first.statusCode()).isEqualTo(200);
        var firstPage = json.readValue(first.body(), HistoryPage.class);
        var expected = deliveriesOnDay.stream().sorted(Comparator.comparing(UUID::toString).reversed()).toList();
        assertThat(firstPage.items()).extracting(HistoryPage.Entry::deliveryId).containsExactlyElementsOf(expected.subList(0, 2));
        assertThat(firstPage.nextCursor()).isNotBlank();
        var second = historyRequest(userId, from, to, 2, firstPage.nextCursor());
        assertThat(second.statusCode()).isEqualTo(200);
        var secondPage = json.readValue(second.body(), HistoryPage.class);
        assertThat(secondPage.items()).extracting(HistoryPage.Entry::deliveryId).containsExactly(expected.getLast());
        assertThat(secondPage.nextCursor()).isNull();

        assertThat(historyRequest(null, from, to, 2, null).statusCode()).isEqualTo(401);
        assertThat(historyRequest(userId, from, to, 2, "not_a_cursor").statusCode()).isEqualTo(400);
        assertThat(historyRequest(userId, to, from, 2, null).statusCode()).isEqualTo(400);
        assertThat(jdbc.sql("SELECT tableoid::regclass::text FROM notification_history WHERE delivery_id = :id")
                .param("id", expected.getFirst()).query(String.class).list()).containsExactly(historyPartition(day));
        var explain = jdbc.sql("""
                EXPLAIN (COSTS OFF) SELECT delivery_id FROM notification_history
                WHERE user_id = :userId AND created_at >= :from AND created_at < :to
                ORDER BY created_at DESC, delivery_id DESC LIMIT 2
                """).param("userId", userId).param("from", from.atOffset(ZoneOffset.UTC))
                .param("to", to.atOffset(ZoneOffset.UTC)).query(String.class).list();
        assertThat(String.join("\n", explain)).contains(historyPartition(day))
                .doesNotContain(historyPartition(day.minusDays(1)), "notification_history_default");
    }

    @Test
    void historyArchivesAColdPartitionAndRoutesLateWebhookUpdatesToItsArchivedCopy() throws Exception {
        long userId = 124;
        UUID id = planDelivery(Channel.EMAIL, userId);
        String messageId = acceptDelivery(id, Channel.EMAIL, EMAIL_PRIMARY);
        LocalDate coldDay = LocalDate.now(ZoneOffset.UTC).minusDays(120);
        Instant from = coldDay.atStartOfDay().toInstant(ZoneOffset.UTC);
        setHistoryTimestamp(id, from.plus(Duration.ofHours(9)));
        historyMaintenance.maintain();

        assertThat(jdbc.sql("SELECT COUNT(*) FROM notification_history WHERE delivery_id = :id")
                .param("id", id).query(Integer.class).single()).isZero();
        String archived = "notification_archive." + historyPartition(coldDay);
        assertThat(jdbc.sql("SELECT status FROM " + archived + " WHERE delivery_id = :id")
                .param("id", id).query(String.class).single()).isEqualTo("ACCEPTED");

        assertThat(signedWebhook(EMAIL_PRIMARY, webhookBody(UUID.randomUUID().toString(), messageId, "DELIVERED"))
                .statusCode()).isEqualTo(204);
        assertThat(jdbc.sql("SELECT status FROM " + archived + " WHERE delivery_id = :id")
                .param("id", id).query(String.class).single()).isEqualTo("DELIVERED");
        assertThat(jdbc.sql("SELECT COUNT(*) FROM notification_history WHERE delivery_id = :id")
                .param("id", id).query(Integer.class).single()).isZero();

        var response = historyRequest(userId, from, from.plus(Duration.ofDays(1)), 50, null);
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(json.readValue(response.body(), HistoryPage.class).items()).isEmpty();
    }

    private UUID planOtp(long userId) {
        return planning.planSms(UUID.randomUUID(), userId, NotificationType.OTP).getFirst().deliveryId();
    }

    private void setHistoryTimestamp(UUID id, Instant time) {
        jdbc.sql("UPDATE notification_deliveries SET created_at = :time WHERE id = :id")
                .param("time", time.atOffset(ZoneOffset.UTC)).param("id", id).update();
    }

    private static String historyPartition(LocalDate day) {
        return "notification_history_" + DateTimeFormatter.BASIC_ISO_DATE.format(day);
    }

    private HttpResponse<String> historyRequest(Long userId, Instant from, Instant to, int limit, String cursor) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/notifications/history?from="
                + from + "&to=" + to + "&limit=" + limit + (cursor == null ? "" : "&cursor=" + cursor)))
                .timeout(Duration.ofSeconds(10)).GET();
        if (userId != null) {
            request.header("X-User-Id", userId.toString());
        }
        try (var client = HttpClient.newHttpClient()) {
            return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        }
    }

    @Test
    void webhookDeduplicatesEventsAndIgnoresAStaleAcceptance() throws Exception {
        UUID id = planDelivery(Channel.EMAIL, 117);
        String messageId = acceptDelivery(id, Channel.EMAIL, EMAIL_PRIMARY);
        String eventId = UUID.randomUUID().toString();
        String delivered = webhookBody(eventId, messageId, "DELIVERED");

        assertThat(signedWebhook(EMAIL_PRIMARY, delivered).statusCode()).isEqualTo(204);
        assertThat(signedWebhook(EMAIL_PRIMARY, delivered).statusCode()).isEqualTo(204);
        assertThat(webhookReceipts(EMAIL_PRIMARY, eventId)).isEqualTo(1);
        assertThat(signedWebhook(EMAIL_PRIMARY, webhookBody(eventId, messageId, "ACCEPTED")).statusCode()).isEqualTo(409);

        assertThat(signedWebhook(EMAIL_PRIMARY, webhookBody(UUID.randomUUID().toString(), messageId, "ACCEPTED"))
                .statusCode()).isEqualTo(204);
        assertThat(status(id)).isEqualTo("DELIVERED");
        assertThat(signedWebhook(EMAIL_PRIMARY, webhookBody(UUID.randomUUID().toString(), messageId, "COMPLAINED"))
                .statusCode()).isEqualTo(204);
        assertThat(signedWebhook(EMAIL_PRIMARY, webhookBody(UUID.randomUUID().toString(), messageId, "DELIVERED"))
                .statusCode()).isEqualTo(204);
        assertThat(status(id)).isEqualTo("COMPLAINED");
    }

    @Test
    void webhookCanBeRetriedAfterTheProviderMessageIdIsRecorded() throws Exception {
        UUID id = planDelivery(Channel.EMAIL, 118);
        var job = new DeliveryJob(id, null);
        var call = processing.claim(job, Channel.EMAIL, NotificationType.ORDER_CREATED, EMAIL_PRIMARY).orElseThrow();
        String messageId = provider.send(call.providerId(), call.idempotencyKey());
        String eventId = UUID.randomUUID().toString();
        String body = webhookBody(eventId, messageId, "DELIVERED");

        var early = signedWebhook(EMAIL_PRIMARY, body);
        assertThat(early.statusCode()).isEqualTo(503);
        assertThat(early.headers().firstValue("Retry-After")).contains("5");
        assertThat(webhookReceipts(EMAIL_PRIMARY, eventId)).isZero();

        processing.accepted(job, call.attemptNumber(), messageId);
        assertThat(signedWebhook(EMAIL_PRIMARY, body).statusCode()).isEqualTo(204);
        assertThat(status(id)).isEqualTo("DELIVERED");
        assertThat(webhookReceipts(EMAIL_PRIMARY, eventId)).isEqualTo(1);
    }

    @Test
    void webhookRejectsTamperedExpiredAndRetargetedSignatures() throws Exception {
        UUID id = planDelivery(Channel.EMAIL, 119);
        String messageId = acceptDelivery(id, Channel.EMAIL, EMAIL_PRIMARY);
        String eventId = UUID.randomUUID().toString();
        String body = webhookBody(eventId, messageId, "DELIVERED");
        String now = Long.toString(Instant.now().getEpochSecond());
        String expired = Long.toString(Instant.now().minusSeconds(600).getEpochSecond());
        String signature = webhookSignature(EMAIL_PRIMARY, now, body);

        assertThat(postWebhook(EMAIL_PRIMARY, now, signature, body + " ").statusCode()).isEqualTo(401);
        assertThat(postWebhook(SMS_PRIMARY, now, signature, body).statusCode()).isEqualTo(401);
        assertThat(postWebhook(EMAIL_PRIMARY, expired, webhookSignature(EMAIL_PRIMARY, expired, body), body)
                .statusCode()).isEqualTo(401);
        assertThat(signedWebhook(EMAIL_PRIMARY, "{}").statusCode()).isEqualTo(400);
        assertThat(signedWebhook(EMAIL_PRIMARY, body + " {}").statusCode()).isEqualTo(400);
        assertThat(signedWebhook(EMAIL_PRIMARY, body.replace("\"" + eventId + "\"", "123")).statusCode())
                .isEqualTo(400);
        assertThat(signedWebhook(EMAIL_PRIMARY, body.replace("\"eventId\":", "\"eventId\":\"other\",\"eventId\":"))
                .statusCode()).isEqualTo(400);
        assertThat(signedWebhook(EMAIL_PRIMARY, " ".repeat(16_385)).statusCode()).isEqualTo(413);
        assertThat(status(id)).isEqualTo("ACCEPTED");
        assertThat(webhookReceipts(EMAIL_PRIMARY, eventId)).isZero();
    }

    @Test
    void webhookCorrelatesWithinTheProviderAndKeepsBouncedTerminal() throws Exception {
        UUID email = planDelivery(Channel.EMAIL, 120);
        UUID sms = planDelivery(Channel.SMS, 121);
        String emailMessage = acceptDelivery(email, Channel.EMAIL, EMAIL_PRIMARY);
        String smsMessage = acceptDelivery(sms, Channel.SMS, SMS_PRIMARY);
        String sharedEventId = UUID.randomUUID().toString();

        assertThat(signedWebhook(SMS_PRIMARY, webhookBody(sharedEventId, emailMessage, "DELIVERED"))
                .statusCode()).isEqualTo(503);
        assertThat(signedWebhook(EMAIL_PRIMARY, webhookBody(sharedEventId, emailMessage, "BOUNCED"))
                .statusCode()).isEqualTo(204);
        assertThat(signedWebhook(SMS_PRIMARY, webhookBody(sharedEventId, smsMessage, "DELIVERED"))
                .statusCode()).isEqualTo(204);
        assertThat(signedWebhook(EMAIL_PRIMARY, webhookBody(UUID.randomUUID().toString(), emailMessage, "DELIVERED"))
                .statusCode()).isEqualTo(204);
        assertThat(status(email)).isEqualTo("BOUNCED");
        assertThat(status(sms)).isEqualTo("DELIVERED");
        assertThat(webhookReceipts(EMAIL_PRIMARY, sharedEventId)).isEqualTo(1);
        assertThat(webhookReceipts(SMS_PRIMARY, sharedEventId)).isEqualTo(1);
    }

    private String acceptDelivery(UUID id, Channel channel, String providerId) {
        var job = new DeliveryJob(id, null);
        var call = processing.claim(job, channel, NotificationType.ORDER_CREATED, providerId).orElseThrow();
        String messageId = provider.send(call.providerId(), call.idempotencyKey());
        processing.accepted(job, call.attemptNumber(), messageId);
        return messageId;
    }

    private int webhookReceipts(String providerId, String eventId) {
        return jdbc.sql("""
                SELECT COUNT(*) FROM notification_provider_webhook_events WHERE provider_id = :provider AND event_id = :event
                """).param("provider", providerId).param("event", eventId).query(Integer.class).single();
    }

    private HttpResponse<Void> signedWebhook(String providerId, String body) throws Exception {
        String now = Long.toString(Instant.now().getEpochSecond());
        return postWebhook(providerId, now, webhookSignature(providerId, now, body), body);
    }

    private HttpResponse<Void> postWebhook(String providerId, String timestamp, String signature, String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/webhooks/providers/" + providerId))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("X-Webhook-Timestamp", timestamp)
                .header("X-Webhook-Signature", signature)
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        try (var client = HttpClient.newHttpClient()) {
            return client.send(request, HttpResponse.BodyHandlers.discarding());
        }
    }

    private static String webhookSignature(String providerId, String timestamp, String body) throws Exception {
        Mac hmac = Mac.getInstance("HmacSHA256");
        hmac.init(new SecretKeySpec(TEST_WEBHOOK_SECRET.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        return HexFormat.of().formatHex(hmac.doFinal((providerId + "." + timestamp + "." + body)
                .getBytes(StandardCharsets.UTF_8)));
    }

    private static String webhookBody(String eventId, String providerMessageId, String type) {
        return """
                {"eventId":"%s","providerMessageId":"%s","type":"%s"}
                """.formatted(eventId, providerMessageId, type);
    }

    private UUID planMarketing(long userId) {
        return planning.planSms(UUID.randomUUID(), userId, NotificationType.MARKETING).getFirst().deliveryId();
    }

    private PreferenceCache.Key marketingCacheKey(long userId) {
        return new PreferenceCache.Key(userId, NotificationType.MARKETING.name(), Channel.SMS.name());
    }

    private void setMarketingPreference(long userId, boolean enabled) {
        jdbc.sql("""
                INSERT INTO notification_preferences (user_id, notification_type, channel, enabled)
                VALUES (:userId, 'MARKETING', 'SMS', :enabled)
                ON CONFLICT (user_id, notification_type, channel)
                DO UPDATE SET enabled = EXCLUDED.enabled, updated_at = CURRENT_TIMESTAMP
                """).param("userId", userId).param("enabled", enabled).update();
    }

    private List<String> attemptStatuses(UUID id) {
        return jdbc.sql("SELECT status FROM notification_attempts WHERE delivery_id = :id ORDER BY attempt_number")
                .param("id", id).query(String.class).list();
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

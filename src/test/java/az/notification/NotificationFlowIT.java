package az.notification;

import az.notification.delivery.Channel;
import az.notification.delivery.DeliveryFailure;
import az.notification.delivery.DeliveryJob;
import az.notification.delivery.DeliveryPlanning;
import az.notification.delivery.DeliveryProcessing;
import az.notification.delivery.NotificationType;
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
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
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
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
        "notification.retry.max-attempts=2", "notification.retry.base-delay-ms=100",
        "notification.retry.max-delay-ms=500", "notification.retry.poll-interval-ms=100"
})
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

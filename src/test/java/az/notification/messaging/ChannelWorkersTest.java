package az.notification.messaging;

import az.notification.delivery.Channel;
import az.notification.delivery.DeliveryFailure;
import az.notification.delivery.DeliveryJob;
import az.notification.delivery.DeliveryProcessing;
import az.notification.delivery.MarketingConsent;
import az.notification.delivery.NotificationType;
import az.notification.delivery.RetryProperties;
import az.notification.provider.ProviderCircuitBreakers;
import az.notification.provider.ProviderLookup;
import az.notification.provider.ProviderRateLimitedException;
import az.notification.provider.SimulatedProvider;
import az.notification.ratelimit.ProviderRateLimiter;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ChannelWorkersTest {
    private static final String EMAIL_PROVIDER = "simulated-email";
    private final UUID deliveryId = UUID.randomUUID();
    private final DeliveryJob job = new DeliveryJob(deliveryId, null);
    private final DeliveryProcessing processing = mock(DeliveryProcessing.class);
    private final SimulatedProvider provider = mock(SimulatedProvider.class);
    private final ProviderRateLimiter limiter = mock(ProviderRateLimiter.class);
    private final ProviderCircuitBreakers circuits = new ProviderCircuitBreakers(
            new RetryProperties(2, 60000, 100, 500, 30000, 1), new SimpleMeterRegistry());
    private final ChannelWorkers worker = new ChannelWorkers(processing, provider, limiter, circuits,
            mock(MarketingConsent.class));

    @BeforeEach
    void selectsThePersistedProvider() {
        when(processing.providerFor(job, Channel.EMAIL, NotificationType.ORDER_CREATED, EMAIL_PROVIDER))
                .thenReturn(Optional.of(EMAIL_PROVIDER));
    }

    @Test
    void reconcilesAnAcceptanceWithoutSendingAgain() {
        when(processing.claim(job, Channel.EMAIL, NotificationType.ORDER_CREATED, EMAIL_PROVIDER))
                .thenReturn(Optional.of(new DeliveryProcessing.ProviderCall(EMAIL_PROVIDER, deliveryId, 1, true)));
        when(provider.findAcceptance(EMAIL_PROVIDER, deliveryId)).thenReturn(new ProviderLookup.Accepted("provider-message"));

        worker.sendEmail(deliveryId.toString());

        verify(processing).accepted(job, 1, "provider-message");
        verify(provider, never()).send(EMAIL_PROVIDER, deliveryId);
        verify(limiter, never()).requirePermit(EMAIL_PROVIDER, NotificationType.ORDER_CREATED);
    }

    @Test
    void persistsAnUnknownOutcomeAndDefersNewJobsWhileTheProviderCircuitIsOpen() {
        when(processing.claim(job, Channel.EMAIL, NotificationType.ORDER_CREATED, EMAIL_PROVIDER))
                .thenReturn(Optional.of(new DeliveryProcessing.ProviderCall(EMAIL_PROVIDER, deliveryId, 1, false)));
        when(provider.send(EMAIL_PROVIDER, deliveryId)).thenThrow(new IllegalStateException("Lost reply"));

        worker.sendEmail(job.encode());
        verify(processing).recordFailure(job, 1, DeliveryFailure.OUTCOME_UNKNOWN, Duration.ZERO);
        assertThat(circuits.forProvider(EMAIL_PROVIDER).getState()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(circuits.forProvider("simulated-push").getState()).isEqualTo(CircuitBreaker.State.CLOSED);

        var nextJob = new DeliveryJob(UUID.randomUUID(), null);
        when(processing.providerFor(nextJob, Channel.EMAIL, NotificationType.ORDER_CREATED, EMAIL_PROVIDER))
                .thenReturn(Optional.of(EMAIL_PROVIDER));
        worker.sendEmail(nextJob.encode());
        verify(processing).deferOpenCircuit(nextJob, Channel.EMAIL, NotificationType.ORDER_CREATED, Duration.ofSeconds(30));
        verify(processing, never()).claim(nextJob, Channel.EMAIL, NotificationType.ORDER_CREATED, EMAIL_PROVIDER);
        verify(provider, never()).send(EMAIL_PROVIDER, nextJob.deliveryId());
    }

    @Test
    void turnsProvider429IntoSharedCooldownAndDefersTheKafkaRecord() {
        when(processing.claim(job, Channel.EMAIL, NotificationType.ORDER_CREATED, EMAIL_PROVIDER))
                .thenReturn(Optional.of(new DeliveryProcessing.ProviderCall(EMAIL_PROVIDER, deliveryId, 1, false)));
        when(provider.send(EMAIL_PROVIDER, deliveryId)).thenThrow(new ProviderRateLimitedException("2"));
        when(limiter.defer(EMAIL_PROVIDER, Duration.ofSeconds(2))).thenReturn(2500L);

        worker.sendEmail(job.encode());
        verify(processing).recordFailure(job, 1, DeliveryFailure.RATE_LIMITED, Duration.ofMillis(2500));
        assertThat(circuits.forProvider(EMAIL_PROVIDER).getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void halfOpenCircuitAllowsTwoRecoveryProbes() {
        var recovery = new ProviderCircuitBreakers(new RetryProperties(2, 60000, 100, 500, 50, 1),
                new SimpleMeterRegistry());
        var breaker = recovery.forProvider(EMAIL_PROVIDER);
        assertThatThrownBy(() -> breaker.executeRunnable(() -> {
            throw new ProviderCircuitBreakers.RecordedFailure(new IllegalStateException());
        })).isInstanceOf(ProviderCircuitBreakers.RecordedFailure.class);

        await().atMost(Duration.ofSeconds(3)).until(breaker::tryAcquirePermission);
        assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.HALF_OPEN);
        assertThat(breaker.tryAcquirePermission()).isTrue();
        assertThat(breaker.tryAcquirePermission()).isFalse();
        breaker.onSuccess(0, java.util.concurrent.TimeUnit.MILLISECONDS);
        breaker.onSuccess(0, java.util.concurrent.TimeUnit.MILLISECONDS);
        assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void inconclusiveLookupSchedulesAnotherLookupWithoutSending() {
        when(processing.claim(job, Channel.EMAIL, NotificationType.ORDER_CREATED, EMAIL_PROVIDER))
                .thenReturn(Optional.of(new DeliveryProcessing.ProviderCall(EMAIL_PROVIDER, deliveryId, 1, true)));
        when(provider.findAcceptance(EMAIL_PROVIDER, deliveryId)).thenReturn(new ProviderLookup.Unknown());

        worker.sendEmail(job.encode());

        verify(processing).recordFailure(job, 1, DeliveryFailure.OUTCOME_UNKNOWN, Duration.ZERO);
        verify(processing, never()).confirmedNonAcceptance(job, 1);
        verify(provider, never()).send(EMAIL_PROVIDER, deliveryId);
    }
}

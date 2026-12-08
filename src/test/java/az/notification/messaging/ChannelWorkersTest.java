package az.notification.messaging;

import az.notification.delivery.Channel;
import az.notification.delivery.DeliveryProcessing;
import az.notification.delivery.NotificationType;
import az.notification.provider.ProviderRateLimitedException;
import az.notification.provider.SimulatedProvider;
import az.notification.ratelimit.ProviderRateLimiter;
import az.notification.ratelimit.RateLimitDeferredException;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ChannelWorkersTest {
    private static final String EMAIL_PROVIDER = "simulated-email";
    private final UUID deliveryId = UUID.randomUUID();
    private final DeliveryProcessing processing = mock(DeliveryProcessing.class);
    private final SimulatedProvider provider = mock(SimulatedProvider.class);
    private final ProviderRateLimiter limiter = mock(ProviderRateLimiter.class);
    private final ChannelWorkers worker = new ChannelWorkers(processing, provider, limiter);

    @Test
    void reconcilesAnAcceptanceWithoutSendingAgain() {
        when(processing.claim(deliveryId, Channel.EMAIL, NotificationType.ORDER_CREATED, EMAIL_PROVIDER))
                .thenReturn(Optional.of(new DeliveryProcessing.ProviderCall(EMAIL_PROVIDER, deliveryId, 1, true)));
        when(provider.findAcceptance(EMAIL_PROVIDER, deliveryId)).thenReturn(Optional.of("provider-message"));

        worker.sendEmail(deliveryId.toString());

        verify(processing).accepted(deliveryId, "provider-message");
        verify(provider, never()).send(EMAIL_PROVIDER, deliveryId);
        verify(limiter, never()).requirePermit(EMAIL_PROVIDER, NotificationType.ORDER_CREATED);
    }

    @Test
    void recordsAnUnknownOutcomeAndLeavesTheKafkaRecordEligibleForRedelivery() {
        when(processing.claim(deliveryId, Channel.EMAIL, NotificationType.ORDER_CREATED, EMAIL_PROVIDER))
                .thenReturn(Optional.of(new DeliveryProcessing.ProviderCall(EMAIL_PROVIDER, deliveryId, 1, false)));
        when(provider.send(EMAIL_PROVIDER, deliveryId)).thenThrow(new IllegalStateException("Lost reply"));

        assertThatThrownBy(() -> worker.sendEmail(deliveryId.toString()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Provider outcome is unknown");
        verify(processing).unknown(deliveryId);
    }

    @Test
    void turnsProvider429IntoSharedCooldownAndDefersTheKafkaRecord() {
        when(processing.claim(deliveryId, Channel.EMAIL, NotificationType.ORDER_CREATED, EMAIL_PROVIDER))
                .thenReturn(Optional.of(new DeliveryProcessing.ProviderCall(EMAIL_PROVIDER, deliveryId, 1, false)));
        when(provider.send(EMAIL_PROVIDER, deliveryId)).thenThrow(new ProviderRateLimitedException("2"));
        when(limiter.defer(EMAIL_PROVIDER, Duration.ofSeconds(2))).thenReturn(2500L);

        assertThatThrownBy(() -> worker.sendEmail(deliveryId.toString()))
                .isInstanceOfSatisfying(RateLimitDeferredException.class, result ->
                        assertThat(result.retryAfterMillis()).isEqualTo(2500L));
        verify(processing).rateLimited(deliveryId, 1);
        verify(processing, never()).unknown(deliveryId);
    }
}

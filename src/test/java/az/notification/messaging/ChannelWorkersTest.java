package az.notification.messaging;

import az.notification.delivery.Channel;
import az.notification.delivery.DeliveryProcessing;
import az.notification.provider.SimulatedProvider;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.UUID;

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
    private final ChannelWorkers worker = new ChannelWorkers(processing, provider);

    @Test
    void reconcilesAnAcceptanceWithoutSendingAgain() {
        when(processing.claim(deliveryId, Channel.EMAIL, EMAIL_PROVIDER))
                .thenReturn(Optional.of(new DeliveryProcessing.ProviderCall(EMAIL_PROVIDER, deliveryId, true)));
        when(provider.findAcceptance(EMAIL_PROVIDER, deliveryId)).thenReturn(Optional.of("provider-message"));

        worker.sendEmail(deliveryId.toString());

        verify(processing).accepted(deliveryId, "provider-message");
        verify(provider, never()).send(EMAIL_PROVIDER, deliveryId);
    }

    @Test
    void recordsAnUnknownOutcomeAndLeavesTheKafkaRecordEligibleForRedelivery() {
        when(processing.claim(deliveryId, Channel.EMAIL, EMAIL_PROVIDER))
                .thenReturn(Optional.of(new DeliveryProcessing.ProviderCall(EMAIL_PROVIDER, deliveryId, false)));
        when(provider.send(EMAIL_PROVIDER, deliveryId)).thenThrow(new IllegalStateException("Lost reply"));

        assertThatThrownBy(() -> worker.sendEmail(deliveryId.toString()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Provider outcome is unknown");
        verify(processing).unknown(deliveryId);
    }
}

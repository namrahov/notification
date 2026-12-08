package az.notification.provider;

import az.notification.delivery.RetryProperties;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
public class ProviderCircuitBreakers {
    private final CircuitBreakerRegistry circuits;
    private final Duration openDuration;

    public ProviderCircuitBreakers(RetryProperties settings, MeterRegistry metrics) {
        openDuration = Duration.ofMillis(settings.circuitOpenMs());
        circuits = CircuitBreakerRegistry.of(CircuitBreakerConfig.custom()
                .failureRateThreshold(50)
                .slidingWindowSize(Math.max(10, settings.circuitMinimumCalls()))
                .minimumNumberOfCalls(settings.circuitMinimumCalls())
                .waitDurationInOpenState(openDuration)
                .permittedNumberOfCallsInHalfOpenState(2)
                .ignoreException(error -> !(error instanceof RecordedFailure))
                .build());
        circuits.getEventPublisher().onEntryAdded(event -> {
            CircuitBreaker circuit = event.getAddedEntry();
            for (var state : CircuitBreaker.State.values()) {
                Gauge.builder("notification.provider.circuit.state", circuit, value -> value.getState() == state ? 1 : 0)
                        .tags("provider", circuit.getName(), "state", state.name())
                        .register(metrics);
            }
        });
    }

    public CircuitBreaker forProvider(String providerId) {
        return circuits.circuitBreaker(providerId);
    }

    public Duration openDuration() {
        return openDuration;
    }

    public static class RecordedFailure extends RuntimeException {
        public RecordedFailure(Throwable cause) {
            super(cause);
        }
    }
}

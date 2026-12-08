package az.notification.delivery;

import az.notification.messaging.Topics;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
class DeliveryDispatchPublisher {
    private static final Logger log = LoggerFactory.getLogger(DeliveryDispatchPublisher.class);

    private final DeliveryDispatchStore store;
    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;
    private final MeterRegistry metrics;

    DeliveryDispatchPublisher(DeliveryDispatchStore store, KafkaTemplate<String, String> kafka, JsonMapper json,
                              MeterRegistry metrics) {
        this.store = store;
        this.kafka = kafka;
        this.json = json;
        this.metrics = metrics;
    }

    @Scheduled(scheduler = "notificationRetryScheduler", fixedDelayString = "${notification.retry.poll-interval-ms:500}")
    void publishDue() {
        var publications = new ArrayList<Publication>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        for (var dispatch : store.claimDue()) {
            if (System.nanoTime() >= deadline) {
                break;
            }
            try {
                publications.add(new Publication(dispatch, send(dispatch)));
            } catch (RuntimeException publishFailure) {
                log.warn("Delivery dispatch could not be queued for Kafka, delivery={}", dispatch.job().deliveryId(), publishFailure);
                break;
            }
        }

        int unconfirmed = 0;
        for (var publication : publications) {
            try {
                publication.ack().get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (ExecutionException | TimeoutException e) {
                unconfirmed++;
                continue;
            }
            markPublished(publication.dispatch());
        }
        if (unconfirmed > 0) {
            log.warn("Kafka did not confirm {} delivery dispatches. The scheduler will retry after their leases expire.", unconfirmed);
        }
    }

    private CompletableFuture<SendResult<String, String>> send(DeliveryDispatchStore.Dispatch dispatch) {
        String key = dispatch.job().deliveryId().toString();
        if (dispatch.deadLetter()) {
            var event = new DeadLetter(dispatch.job().deliveryId(), dispatch.channel(), dispatch.type(),
                    dispatch.attempts(), dispatch.failure());
            return kafka.send(Topics.DEAD_LETTER, key, json.writeValueAsString(event));
        }
        return kafka.send(Topics.forDelivery(dispatch.channel(), dispatch.type()), key, dispatch.job().encode());
    }

    private void markPublished(DeliveryDispatchStore.Dispatch dispatch) {
        store.markPublished(dispatch.job());
        if (dispatch.deadLetter()) {
            metrics.counter("notification.delivery.dlq.published", "channel", dispatch.channel().name()).increment();
            log.warn("Delivery {} moved to the DLQ after {} attempts ({})",
                    dispatch.job().deliveryId(), dispatch.attempts(), dispatch.failure());
        } else {
            metrics.counter("notification.delivery.retry.published", "channel", dispatch.channel().name()).increment();
        }
    }

    private record Publication(DeliveryDispatchStore.Dispatch dispatch, CompletableFuture<SendResult<String, String>> ack) {
    }

    private record DeadLetter(UUID deliveryId, Channel channel, NotificationType type, int attempts, DeliveryFailure reason) {
    }
}

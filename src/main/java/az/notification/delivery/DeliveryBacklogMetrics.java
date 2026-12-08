package az.notification.delivery;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;

@Component
public class DeliveryBacklogMetrics {
    private final JdbcClient jdbc;

    public DeliveryBacklogMetrics(JdbcClient jdbc, MeterRegistry metrics) {
        this.jdbc = jdbc;
        for (Channel channel : Channel.values()) {
            Gauge.builder("notification.delivery.oldest.pending", this, backlog -> backlog.ageSeconds(channel))
                    .baseUnit("seconds")
                    .tag("channel", channel.name())
                    .register(metrics);
        }
    }

    private long ageSeconds(Channel channel) {
        return jdbc.sql("""
                SELECT MIN(created_at) FROM notification_deliveries
                WHERE channel = :channel AND status IN ('PENDING', 'PROCESSING', 'UNKNOWN', 'RETRY_PENDING')
                """).param("channel", channel.name())
                .query(OffsetDateTime.class)
                .optional()
                .map(oldest -> Math.max(0, Duration.between(oldest.toInstant(), Instant.now()).toSeconds()))
                .orElse(0L);
    }
}

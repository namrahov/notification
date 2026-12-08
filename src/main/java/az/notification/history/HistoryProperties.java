package az.notification.history;

import jakarta.validation.constraints.Min;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.LocalDate;

@Validated
@ConfigurationProperties("notification.history")
public record HistoryProperties(@Min(1) int retentionDays) {
    LocalDate oldestActiveDay(LocalDate today) {
        return today.minusDays(retentionDays - 1L);
    }
}

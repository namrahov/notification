package az.notification.history;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;

@Service
public class HistoryService {
    private final HistoryRepository repository;
    private final HistoryProperties properties;

    HistoryService(HistoryRepository repository, HistoryProperties properties) {
        this.repository = repository;
        this.properties = properties;
    }

    @Transactional(readOnly = true)
    public HistoryPage page(long userId, Instant from, Instant to, int limit, String token) {
        if (!from.isBefore(to) || limit < 1 || limit > 100) {
            throw new IllegalArgumentException("Expected from < to and a limit between 1 and 100");
        }
        HistoryCursor cursor = token == null ? null : HistoryCursor.decode(token);
        if (cursor != null && (cursor.createdAt().isBefore(from) || !cursor.createdAt().isBefore(to))) {
            throw new IllegalArgumentException("History cursor lies outside the requested range");
        }

        Instant activeFrom = properties.oldestActiveDay(LocalDate.now(ZoneOffset.UTC))
                .atStartOfDay().toInstant(ZoneOffset.UTC);
        Instant lower = from.isBefore(activeFrom) ? activeFrom : from;
        Instant now = Instant.now();
        Instant upper = to.isAfter(now) ? now : to;
        if (!lower.isBefore(upper)) {
            return new HistoryPage(List.of(), null);
        }

        var entries = repository.list(userId, lower, upper, cursor, limit + 1);
        if (entries.size() <= limit) {
            return new HistoryPage(entries, null);
        }
        var page = List.copyOf(entries.subList(0, limit));
        var last = page.getLast();
        return new HistoryPage(page, new HistoryCursor(last.createdAt(), last.deliveryId()).encode());
    }
}

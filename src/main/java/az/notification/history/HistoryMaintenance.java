package az.notification.history;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDate;
import java.time.ZoneOffset;

@Component
public class HistoryMaintenance {
    private final HistoryRepository repository;
    private final HistoryProperties properties;

    HistoryMaintenance(HistoryRepository repository, HistoryProperties properties) {
        this.repository = repository;
        this.properties = properties;
    }

    @Transactional
    @Scheduled(scheduler = "notificationHistoryScheduler",
            fixedDelayString = "${notification.history.maintenance-interval-ms:3600000}")
    public void maintain() {
        if (!repository.tryMaintenanceLock()) {
            return;
        }
        LocalDate today = LocalDate.now(ZoneOffset.UTC);
        for (int daysAhead = 0; daysAhead <= 2; daysAhead++) {
            repository.ensurePartition(today.plusDays(daysAhead));
        }
        repository.unpartitionedDays().forEach(repository::ensurePartition);
        repository.archiveCandidates(properties.oldestActiveDay(today)).forEach(repository::archivePartition);
    }
}

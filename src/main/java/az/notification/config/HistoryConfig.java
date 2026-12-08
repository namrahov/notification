package az.notification.config;

import az.notification.history.HistoryProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

@Configuration
@EnableConfigurationProperties(HistoryProperties.class)
public class HistoryConfig {
    @Bean
    ThreadPoolTaskScheduler notificationHistoryScheduler() {
        var scheduler = new ThreadPoolTaskScheduler();
        scheduler.setThreadNamePrefix("notification-history-");
        return scheduler;
    }
}

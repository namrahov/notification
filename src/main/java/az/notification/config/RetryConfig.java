package az.notification.config;

import az.notification.delivery.RetryProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

@Configuration
@EnableScheduling
@EnableConfigurationProperties(RetryProperties.class)
public class RetryConfig {
    @Bean
    ThreadPoolTaskScheduler notificationRetryScheduler() {
        var scheduler = new ThreadPoolTaskScheduler();
        scheduler.setThreadNamePrefix("notification-retry-");
        return scheduler;
    }

    @Bean
    ThreadPoolTaskScheduler preferenceInvalidationScheduler() {
        var scheduler = new ThreadPoolTaskScheduler();
        scheduler.setThreadNamePrefix("notification-preference-invalidation-");
        return scheduler;
    }
}

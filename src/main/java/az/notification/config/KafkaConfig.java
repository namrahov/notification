package az.notification.config;

import az.notification.messaging.Topics;
import az.notification.ratelimit.RateLimitDeferredException;
import az.notification.ratelimit.RateLimitProperties;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.ContainerPausingBackOffHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ListenerContainerPauseService;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.util.backoff.FixedBackOff;
import tools.jackson.core.JacksonException;

@Configuration
@EnableConfigurationProperties(RateLimitProperties.class)
public class KafkaConfig {
    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);

    @Bean
    KafkaAdmin.NewTopics notificationTopics() {
        return new KafkaAdmin.NewTopics(topic(Topics.ORDER_CREATED), topic(Topics.PUSH),
                topic(Topics.EMAIL), topic(Topics.SMS), topic(Topics.SMS_OTP_REQUESTED), topic(Topics.SMS_MARKETING_REQUESTED),
                topic(Topics.SMS_OTP), topic(Topics.SMS_MARKETING), topic(Topics.DEAD_LETTER));
    }

    @Bean
    ThreadPoolTaskScheduler kafkaPauseScheduler() {
        var scheduler = new ThreadPoolTaskScheduler();
        scheduler.setThreadNamePrefix("notification-kafka-pause-");
        return scheduler;
    }

    @Bean
    DefaultErrorHandler notificationErrorHandler(KafkaListenerEndpointRegistry registry,
                                                 ThreadPoolTaskScheduler kafkaPauseScheduler) {
        var pause = new ContainerPausingBackOffHandler(new ListenerContainerPauseService(registry, kafkaPauseScheduler)) {
            @Override
            public void onNextBackOff(MessageListenerContainer container, Exception failure, long interval) {
                Throwable cause = NestedExceptionUtils.getMostSpecificCause(failure);
                long delay = cause instanceof RateLimitDeferredException deferred ? deferred.retryAfterMillis() : interval;
                super.onNextBackOff(container, failure, delay);
            }
        };
        var handler = new DefaultErrorHandler((record, failure) ->
                log.error("Discarded invalid Kafka record {}-{} at offset {} ({}).",
                        record.topic(), record.partition(), record.offset(),
                        NestedExceptionUtils.getMostSpecificCause(failure).getClass().getSimpleName()),
                new FixedBackOff(1_000L, FixedBackOff.UNLIMITED_ATTEMPTS), pause);
        handler.addNotRetryableExceptions(JacksonException.class, IllegalArgumentException.class);
        return handler;
    }

    private static NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(3).replicas(1).build();
    }
}

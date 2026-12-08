package az.notification.config;

import az.notification.messaging.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;
import tools.jackson.core.JacksonException;

@Configuration
public class KafkaConfig {
    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);

    @Bean
    KafkaAdmin.NewTopics notificationTopics() {
        return new KafkaAdmin.NewTopics(topic(Topics.ORDER_CREATED), topic(Topics.PUSH),
                topic(Topics.EMAIL), topic(Topics.SMS));
    }

    @Bean
    DefaultErrorHandler notificationErrorHandler() {
        var handler = new DefaultErrorHandler((record, failure) ->
                log.error("Discarded invalid Kafka record {}-{} at offset {} ({}).",
                        record.topic(), record.partition(), record.offset(),
                        NestedExceptionUtils.getMostSpecificCause(failure).getClass().getSimpleName()),
                new FixedBackOff(1_000L, FixedBackOff.UNLIMITED_ATTEMPTS));
        handler.addNotRetryableExceptions(JacksonException.class, IllegalArgumentException.class);
        return handler;
    }

    private static NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(3).replicas(1).build();
    }
}

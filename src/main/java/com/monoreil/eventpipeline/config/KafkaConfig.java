package com.monoreil.eventpipeline.config;

import com.monoreil.eventpipeline.exception.InvalidEventPayloadException;
import com.monoreil.eventpipeline.service.DlqService;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin.NewTopics;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {

    @Bean
    public NewTopics eventTopics(KafkaProperties properties) {
        return new NewTopics(
                TopicBuilder.name(properties.topics().events()).partitions(3).replicas(1).build(),
                TopicBuilder.name(properties.topics().dlq()).partitions(3).replicas(1).build());
    }

    /**
     * 일시적 오류는 backoff 간격으로 재시도하고, 모두 실패하면 DLQ 로 넘긴다.
     * payload 자체가 잘못된 InvalidEventPayloadException 은 재시도해도 소용없으므로 즉시 DLQ 로 보낸다.
     */
    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaProperties properties, DlqService dlqService) {
        int maxAttempts = Math.max(1, properties.retry().maxAttempts());
        long backoffMs = Math.max(0, properties.retry().backoffMs());
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                (record, exception) -> dlqService.capture(record, exception),
                new FixedBackOff(backoffMs, maxAttempts - 1));
        errorHandler.addNotRetryableExceptions(InvalidEventPayloadException.class);
        return errorHandler;
    }
}

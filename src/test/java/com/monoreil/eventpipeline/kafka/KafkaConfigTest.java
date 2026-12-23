package com.monoreil.eventpipeline.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.monoreil.eventpipeline.config.KafkaConfig;
import com.monoreil.eventpipeline.config.KafkaProperties;
import com.monoreil.eventpipeline.exception.InvalidEventPayloadException;
import com.monoreil.eventpipeline.service.DlqService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaAdmin.NewTopics;
import org.springframework.kafka.listener.DefaultErrorHandler;

class KafkaConfigTest {

    private final KafkaConfig config = new KafkaConfig();
    private final KafkaProperties properties = new KafkaProperties(
            new KafkaProperties.Topics("events.raw", "events.dlq"),
            new KafkaProperties.Consumer("test-group"),
            new KafkaProperties.Retry(3, 10));

    @Test
    void eventTopics_buildsBothTopicDefinitions() {
        NewTopics topics = config.eventTopics(properties);

        assertThat(topics).isNotNull();
    }

    @Test
    void errorHandler_nonRetryableExceptionIsCapturedIntoDlqImmediately() {
        DlqService dlqService = mock(DlqService.class);
        DefaultErrorHandler errorHandler = config.kafkaErrorHandler(properties, dlqService);
        ConsumerRecord<String, String> record = new ConsumerRecord<>("events.raw", 0, 0L, "k", "{bad");
        InvalidEventPayloadException exception = new InvalidEventPayloadException("bad payload");

        errorHandler.handleOne(exception, record, null, null);

        verify(dlqService).capture(record, exception);
    }
}

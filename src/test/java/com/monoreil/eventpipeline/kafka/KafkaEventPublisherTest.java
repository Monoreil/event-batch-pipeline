package com.monoreil.eventpipeline.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.monoreil.eventpipeline.config.KafkaProperties;
import com.monoreil.eventpipeline.domain.EventMessage;
import com.monoreil.eventpipeline.exception.EventPublishException;
import com.monoreil.eventpipeline.support.TestPayloads;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

@ExtendWith(MockitoExtension.class)
class KafkaEventPublisherTest {

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private ObjectMapper objectMapper;
    private KafkaProperties properties;
    private KafkaEventPublisher publisher;
    private EventMessage message;

    @BeforeEach
    void setUp() {
        objectMapper = TestPayloads.objectMapper();
        properties = new KafkaProperties(
                new KafkaProperties.Topics("events.raw", "events.dlq"),
                new KafkaProperties.Consumer("test-group"),
                new KafkaProperties.Retry(3, 20));
        publisher = new KafkaEventPublisher(kafkaTemplate, objectMapper, properties);
        message = new EventMessage("e-1", "ORDER_COMPLETED", "u-1",
                OffsetDateTime.parse("2026-01-15T10:00:00+09:00"), "idem-1", Map.of("amount", 1000));
    }

    @AfterEach
    void tearDown() {
        Thread.interrupted();
    }

    @Test
    void publish_sendsJsonUsingEventIdAsKey() throws Exception {
        @SuppressWarnings("unchecked")
        CompletableFuture<SendResult<String, String>> future = mock(CompletableFuture.class);
        when(future.get(5000L, TimeUnit.MILLISECONDS)).thenReturn(null);
        when(kafkaTemplate.send(eq("events.raw"), eq("e-1"), any())).thenReturn(future);

        publisher.publish(message);

        ArgumentCaptor<String> payloadCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(eq("events.raw"), eq("e-1"), payloadCaptor.capture());
        assertThat(payloadCaptor.getValue()).isEqualTo(objectMapper.writeValueAsString(message));
    }

    @Test
    void publish_kafkaFailureBecomesEventPublishException() {
        when(kafkaTemplate.send(eq("events.raw"), eq("e-1"), any()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker down")));

        assertThatThrownBy(() -> publisher.publish(message))
                .isInstanceOf(EventPublishException.class)
                .hasMessageContaining("e-1");
    }

    @Test
    void publish_interruptedBecomesEventPublishExceptionAndRestoresFlag() throws Exception {
        @SuppressWarnings("unchecked")
        CompletableFuture<SendResult<String, String>> future = mock(CompletableFuture.class);
        when(future.get(5000L, TimeUnit.MILLISECONDS)).thenThrow(new InterruptedException("stop"));
        when(kafkaTemplate.send(eq("events.raw"), eq("e-1"), any())).thenReturn(future);

        assertThatThrownBy(() -> publisher.publish(message))
                .isInstanceOf(EventPublishException.class)
                .hasMessageContaining("Interrupted");
        assertThat(Thread.currentThread().isInterrupted()).isTrue();
    }

    @Test
    void publish_unserializablePayloadBecomesEventPublishException() {
        EventMessage bad = new EventMessage("e-2", "SIGNUP", "u-1",
                OffsetDateTime.parse("2026-01-15T10:00:00+09:00"), null, Map.of("bad", new Object()));

        assertThatThrownBy(() -> publisher.publish(bad))
                .isInstanceOf(EventPublishException.class)
                .hasMessageContaining("serialize");
    }
}

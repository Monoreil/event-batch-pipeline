package com.monoreil.eventpipeline.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.monoreil.eventpipeline.config.KafkaProperties;
import com.monoreil.eventpipeline.domain.DlqEvent;
import com.monoreil.eventpipeline.domain.DlqStatus;
import com.monoreil.eventpipeline.domain.ProcessingOutcome;
import com.monoreil.eventpipeline.exception.ConflictException;
import com.monoreil.eventpipeline.exception.InvalidEventPayloadException;
import com.monoreil.eventpipeline.exception.InvalidRequestException;
import com.monoreil.eventpipeline.exception.NotFoundException;
import com.monoreil.eventpipeline.mapper.DlqMapper;
import com.monoreil.eventpipeline.support.TestPayloads;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

@ExtendWith(MockitoExtension.class)
class DlqServiceTest {

    @Mock
    private DlqMapper dlqMapper;

    @Mock
    private EventProcessingService processingService;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private ObjectMapper objectMapper;
    private KafkaProperties kafkaProperties;
    private DlqService service;

    @BeforeEach
    void setUp() {
        objectMapper = TestPayloads.objectMapper();
        kafkaProperties = new KafkaProperties(
                new KafkaProperties.Topics("events.raw", "events.dlq"),
                new KafkaProperties.Consumer("test-group"),
                new KafkaProperties.Retry(3, 20));
        service = new DlqService(dlqMapper, processingService, kafkaTemplate, objectMapper, kafkaProperties);
    }

    private DlqEvent dlqEntity(long id, String payload, DlqStatus status) {
        DlqEvent event = new DlqEvent();
        event.setId(id);
        event.setEventId("e-1");
        event.setPayload(payload);
        event.setStatus(status);
        event.setRetryCount(0);
        return event;
    }

    @Test
    void capture_persistsRecordAndPublishesEnvelopeToDlqTopic() {
        doAnswer(invocation -> {
            DlqEvent entity = invocation.getArgument(0);
            entity.setId(7L);
            return 1;
        }).when(dlqMapper).insert(any(DlqEvent.class));
        ConsumerRecord<String, String> record = new ConsumerRecord<>("events.raw", 2, 15L, "e-1",
                "{\"eventId\":\"e-1\",\"idempotencyKey\":\"idem-1\"}");
        InvalidEventPayloadException error = new InvalidEventPayloadException("Malformed event payload");

        DlqEvent captured = service.capture(record, error);

        assertThat(captured.getId()).isEqualTo(7L);
        ArgumentCaptor<DlqEvent> entityCaptor = ArgumentCaptor.forClass(DlqEvent.class);
        verify(dlqMapper).insert(entityCaptor.capture());
        DlqEvent saved = entityCaptor.getValue();
        assertThat(saved.getEventId()).isEqualTo("e-1");
        assertThat(saved.getIdempotencyKey()).isEqualTo("idem-1");
        assertThat(saved.getSourceTopic()).isEqualTo("events.raw");
        assertThat(saved.getSourcePartition()).isEqualTo(2);
        assertThat(saved.getSourceOffset()).isEqualTo(15L);
        assertThat(saved.getStatus()).isEqualTo(DlqStatus.PENDING);
        assertThat(saved.getRetryCount()).isZero();
        assertThat(saved.getErrorMessage()).contains("InvalidEventPayloadException").contains("Malformed event payload");

        ArgumentCaptor<String> envelopeCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(eq("events.dlq"), eq("e-1"), envelopeCaptor.capture());
        assertThat(envelopeCaptor.getValue())
                .contains("\"dlqId\":7")
                .contains("\"eventId\":\"e-1\"")
                .contains("\"sourceOffset\":15")
                .contains("\"payload\":\"{");
    }

    @Test
    void capture_nonJsonPayloadAndMissingKafkaSinkDoesNotThrow() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("events.raw", 0, 1L, null, "{not-json");
        when(kafkaTemplate.send(anyString(), any(), anyString())).thenThrow(new RuntimeException("kafka down"));

        DlqEvent captured = service.capture(record, new IllegalStateException());

        assertThat(captured.getEventId()).isNull();
        assertThat(captured.getPayload()).isEqualTo("{not-json");
        assertThat(captured.getErrorMessage()).contains("IllegalStateException");
        verify(dlqMapper).insert(any(DlqEvent.class));
    }

    @Test
    void capture_dbFailureStillPublishesToDlqTopicAndHandlesNullError() {
        doThrow(new RuntimeException("db down")).when(dlqMapper).insert(any(DlqEvent.class));
        ConsumerRecord<String, String> record = new ConsumerRecord<>("events.raw", 0, 2L, null, null);

        DlqEvent captured = service.capture(record, null);

        assertThat(captured.getPayload()).isEmpty();
        assertThat(captured.getErrorMessage()).isEqualTo("Unknown error");
        ArgumentCaptor<String> envelopeCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(eq("events.dlq"), isNull(), envelopeCaptor.capture());
        assertThat(envelopeCaptor.getValue()).contains("\"dlqId\":null");
    }

    @Test
    void capture_truncatesOversizedIdentifiersAndErrorMessage() {
        String longId = "x".repeat(100);
        String longKey = "k".repeat(200);
        String payload = "{\"eventId\":\"" + longId + "\",\"idempotencyKey\":\"" + longKey + "\"}";
        ConsumerRecord<String, String> record = new ConsumerRecord<>("t".repeat(200), 0, 0L, null, payload);
        RuntimeException error = new RuntimeException("m".repeat(2000));

        DlqEvent captured = service.capture(record, error);

        assertThat(captured.getEventId()).hasSize(64);
        assertThat(captured.getIdempotencyKey()).hasSize(128);
        assertThat(captured.getSourceTopic()).hasSize(128);
        assertThat(captured.getErrorMessage()).hasSize(1000);
    }

    @Test
    void list_delegatesAndValidatesLimit() {
        when(dlqMapper.findAll(DlqStatus.PENDING, 10)).thenReturn(List.of(dlqEntity(1L, "p", DlqStatus.PENDING)));

        List<DlqEvent> events = service.list(DlqStatus.PENDING, 10);

        assertThat(events).hasSize(1);
        assertThatThrownBy(() -> service.list(null, 0)).isInstanceOf(InvalidRequestException.class);
        assertThatThrownBy(() -> service.list(null, 201)).isInstanceOf(InvalidRequestException.class);
    }

    @Test
    void retry_unknownIdThrowsNotFound() {
        when(dlqMapper.findById(99L)).thenReturn(null);

        assertThatThrownBy(() -> service.retry(99L))
                .isInstanceOf(NotFoundException.class)
                .hasMessageContaining("99");
    }

    @Test
    void retry_alreadyRetriedThrowsConflict() {
        when(dlqMapper.findById(1L)).thenReturn(dlqEntity(1L, "payload", DlqStatus.RETRIED));

        assertThatThrownBy(() -> service.retry(1L))
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("already retried");
        verify(processingService, never()).processRaw(anyString());
    }

    @Test
    void retry_successMarksRetried() {
        DlqEvent pending = dlqEntity(1L, "payload", DlqStatus.PENDING);
        DlqEvent retried = dlqEntity(1L, "payload", DlqStatus.RETRIED);
        when(dlqMapper.findById(1L)).thenReturn(pending, retried);
        when(processingService.processRaw("payload")).thenReturn(ProcessingOutcome.INSERTED);

        DlqEvent result = service.retry(1L);

        assertThat(result.getStatus()).isEqualTo(DlqStatus.RETRIED);
        verify(dlqMapper).updateRetryResult(1L, DlqStatus.RETRIED, null);
    }

    @Test
    void retry_processingFailureMarksFailedWithErrorMessage() {
        DlqEvent pending = dlqEntity(1L, "bad-payload", DlqStatus.PENDING);
        DlqEvent failed = dlqEntity(1L, "bad-payload", DlqStatus.FAILED);
        when(dlqMapper.findById(1L)).thenReturn(pending, failed);
        when(processingService.processRaw("bad-payload"))
                .thenThrow(new InvalidEventPayloadException("Malformed event payload"));

        DlqEvent result = service.retry(1L);

        assertThat(result.getStatus()).isEqualTo(DlqStatus.FAILED);
        verify(dlqMapper).updateRetryResult(1L, DlqStatus.FAILED,
                "InvalidEventPayloadException: Malformed event payload");
    }

    @Test
    void retry_processingFailureMessageIsTruncated() {
        DlqEvent pending = dlqEntity(2L, "bad", DlqStatus.FAILED);
        when(dlqMapper.findById(2L)).thenReturn(pending, pending);
        when(processingService.processRaw("bad")).thenThrow(new RuntimeException("e".repeat(1500)));

        service.retry(2L);

        ArgumentCaptor<String> messageCaptor = ArgumentCaptor.forClass(String.class);
        verify(dlqMapper).updateRetryResult(eq(2L), eq(DlqStatus.FAILED), messageCaptor.capture());
        assertThat(messageCaptor.getValue()).hasSize(1000);
    }
}

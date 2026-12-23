package com.monoreil.eventpipeline.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.monoreil.eventpipeline.domain.EventMessage;
import com.monoreil.eventpipeline.domain.IngestResult;
import com.monoreil.eventpipeline.domain.IngestStatus;
import com.monoreil.eventpipeline.dto.EventIngestRequest;
import com.monoreil.eventpipeline.exception.EventPublishException;
import com.monoreil.eventpipeline.exception.InvalidRequestException;
import com.monoreil.eventpipeline.kafka.EventPublisher;
import com.monoreil.eventpipeline.mapper.EventIdempotencyMapper;
import java.time.OffsetDateTime;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DuplicateKeyException;

@ExtendWith(MockitoExtension.class)
class EventIngestionServiceTest {

    @Mock
    private EventIdempotencyMapper idempotencyMapper;

    @Mock
    private EventPublisher eventPublisher;

    private EventIngestionService service;

    @BeforeEach
    void setUp() {
        service = new EventIngestionService(idempotencyMapper, eventPublisher);
    }

    private EventIngestRequest request(String idempotencyKey) {
        return new EventIngestRequest("ORDER_COMPLETED", "u-1",
                OffsetDateTime.parse("2026-01-15T10:00:00+09:00"), Map.of("amount", 1000), idempotencyKey);
    }

    @Test
    void ingest_firstRequestIsClaimedAndPublished() {
        when(idempotencyMapper.insert(eq("idem-1"), anyString())).thenReturn(1);

        IngestResult result = service.ingest(request(null), "idem-1");

        assertThat(result.status()).isEqualTo(IngestStatus.ACCEPTED);
        assertThat(result.idempotencyKey()).isEqualTo("idem-1");
        assertThat(result.eventId()).isNotBlank();

        ArgumentCaptor<EventMessage> messageCaptor = ArgumentCaptor.forClass(EventMessage.class);
        verify(eventPublisher).publish(messageCaptor.capture());
        EventMessage message = messageCaptor.getValue();
        assertThat(message.eventId()).isEqualTo(result.eventId());
        assertThat(message.eventType()).isEqualTo("ORDER_COMPLETED");
        assertThat(message.userId()).isEqualTo("u-1");
        assertThat(message.idempotencyKey()).isEqualTo("idem-1");
        assertThat(message.properties()).containsEntry("amount", 1000);
        verify(idempotencyMapper).insert("idem-1", result.eventId());
    }

    @Test
    void ingest_headerKeyTakesPrecedenceOverBodyKey() {
        when(idempotencyMapper.insert(eq("header-key"), anyString())).thenReturn(1);

        IngestResult result = service.ingest(request("body-key"), " header-key ");

        assertThat(result.idempotencyKey()).isEqualTo("header-key");
    }

    @Test
    void ingest_usesBodyKeyWhenHeaderMissing() {
        when(idempotencyMapper.insert(eq("body-key"), anyString())).thenReturn(1);

        IngestResult result = service.ingest(request("body-key"), null);

        assertThat(result.idempotencyKey()).isEqualTo("body-key");
    }

    @Test
    void ingest_missingIdempotencyKeyIsRejected() {
        assertThatThrownBy(() -> service.ingest(request("  "), null))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("Idempotency");
        verify(idempotencyMapper, never()).insert(anyString(), anyString());
    }

    @Test
    void ingest_tooLongIdempotencyKeyIsRejected() {
        assertThatThrownBy(() -> service.ingest(request(null), "k".repeat(129)))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("128");
    }

    @Test
    void ingest_duplicateKeyReturnsExistingEventWithoutPublishing() {
        when(idempotencyMapper.insert(eq("idem-1"), anyString()))
                .thenThrow(new DuplicateKeyException("duplicate idempotency key"));
        when(idempotencyMapper.findEventIdByKey("idem-1")).thenReturn("existing-event-id");

        IngestResult result = service.ingest(request(null), "idem-1");

        assertThat(result.status()).isEqualTo(IngestStatus.DUPLICATE);
        assertThat(result.eventId()).isEqualTo("existing-event-id");
        verify(eventPublisher, never()).publish(any());
    }

    @Test
    void ingest_duplicateKeyWithMissingExistingRowFallsBackToGeneratedId() {
        when(idempotencyMapper.insert(eq("idem-1"), anyString()))
                .thenThrow(new DuplicateKeyException("duplicate idempotency key"));
        when(idempotencyMapper.findEventIdByKey("idem-1")).thenReturn(null);

        IngestResult result = service.ingest(request(null), "idem-1");

        assertThat(result.status()).isEqualTo(IngestStatus.DUPLICATE);
        assertThat(result.eventId()).isNotBlank();
    }

    @Test
    void ingest_publishFailureReleasesIdempotencyKey() {
        when(idempotencyMapper.insert(eq("idem-1"), anyString())).thenReturn(1);
        doThrow(new EventPublishException("kafka down", new RuntimeException("boom")))
                .when(eventPublisher).publish(any());

        assertThatThrownBy(() -> service.ingest(request(null), "idem-1"))
                .isInstanceOf(EventPublishException.class);

        verify(idempotencyMapper).deleteByIdempotencyKey("idem-1");
    }
}

package com.monoreil.eventpipeline.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.monoreil.eventpipeline.domain.EventMessage;
import com.monoreil.eventpipeline.domain.ProcessingOutcome;
import com.monoreil.eventpipeline.exception.InvalidEventPayloadException;
import com.monoreil.eventpipeline.mapper.EventRecordMapper;
import com.monoreil.eventpipeline.support.TestPayloads;
import java.time.LocalDate;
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
class EventProcessingServiceTest {

    @Mock
    private EventRecordMapper eventRecordMapper;

    private ObjectMapper objectMapper;
    private EventProcessingService service;

    @BeforeEach
    void setUp() {
        objectMapper = TestPayloads.objectMapper();
        service = new EventProcessingService(objectMapper, eventRecordMapper, java.time.ZoneId.of("Asia/Seoul"));
    }

    @Test
    void processRaw_insertsValidEventAndDerivesKoreanBusinessDate() {
        String payload = TestPayloads.validEventJson("e-1", "ORDER_COMPLETED", "u-1", "2026-01-15T10:00:00+09:00");
        when(eventRecordMapper.insert(eq("e-1"), eq("ORDER_COMPLETED"), eq("u-1"),
                eq(LocalDate.of(2026, 1, 15)), any(), any())).thenReturn(1);

        ProcessingOutcome outcome = service.processRaw(payload);

        assertThat(outcome).isEqualTo(ProcessingOutcome.INSERTED);
        ArgumentCaptor<OffsetDateTime> occurredCaptor = ArgumentCaptor.forClass(OffsetDateTime.class);
        ArgumentCaptor<String> propertiesCaptor = ArgumentCaptor.forClass(String.class);
        verify(eventRecordMapper).insert(eq("e-1"), eq("ORDER_COMPLETED"), eq("u-1"),
                eq(LocalDate.of(2026, 1, 15)), occurredCaptor.capture(), propertiesCaptor.capture());
        assertThat(occurredCaptor.getValue()).isEqualTo(OffsetDateTime.parse("2026-01-15T10:00:00+09:00"));
        assertThat(propertiesCaptor.getValue()).isEqualTo("{\"amount\":1000}");
    }

    @Test
    void processRaw_utcMidnightCrossingUsesAsiaSeoulDate() {
        String payload = TestPayloads.validEventJson("e-utc", "PAGE_VIEW", "u-1", "2026-01-15T15:30:00Z");
        when(eventRecordMapper.insert(eq("e-utc"), eq("PAGE_VIEW"), eq("u-1"),
                eq(LocalDate.of(2026, 1, 16)), any(), any())).thenReturn(1);

        assertThat(service.processRaw(payload)).isEqualTo(ProcessingOutcome.INSERTED);
    }

    @Test
    void processRaw_duplicateEventIsIdempotent() {
        String payload = TestPayloads.validEventJson("e-dup", "ORDER_COMPLETED", "u-1", "2026-01-15T10:00:00+09:00");
        when(eventRecordMapper.insert(any(), any(), any(), any(), any(), any()))
                .thenThrow(new DuplicateKeyException("duplicate event_id"));

        assertThat(service.processRaw(payload)).isEqualTo(ProcessingOutcome.DUPLICATE);
    }

    @Test
    void processMessage_withoutPropertiesStoresNull() {
        EventMessage message = new EventMessage("e-2", "SIGNUP", "u-2",
                OffsetDateTime.parse("2026-01-15T10:00:00+09:00"), null, null);
        when(eventRecordMapper.insert(eq("e-2"), eq("SIGNUP"), eq("u-2"),
                eq(LocalDate.of(2026, 1, 15)), any(), isNull())).thenReturn(1);

        assertThat(service.processMessage(message)).isEqualTo(ProcessingOutcome.INSERTED);
    }

    @Test
    void processRaw_rejectsBlankOrNullOrMalformedPayload() {
        assertThatThrownBy(() -> service.processRaw(null))
                .isInstanceOf(InvalidEventPayloadException.class)
                .hasMessageContaining("must not be blank");
        assertThatThrownBy(() -> service.processRaw("   "))
                .isInstanceOf(InvalidEventPayloadException.class);
        assertThatThrownBy(() -> service.processRaw("{not-json"))
                .isInstanceOf(InvalidEventPayloadException.class)
                .hasMessageContaining("Malformed event payload");
    }

    @Test
    void processRaw_rejectsInvalidFields() {
        String valid = TestPayloads.validEventJson("e-3", "ORDER_COMPLETED", "u-1", "2026-01-15T10:00:00+09:00");

        assertThatThrownBy(() -> service.processRaw(valid.replace("\"e-3\"", "\"\"")))
                .isInstanceOf(InvalidEventPayloadException.class).hasMessageContaining("eventId");
        assertThatThrownBy(() -> service.processRaw(valid.replace("e-3", "x".repeat(65))))
                .isInstanceOf(InvalidEventPayloadException.class).hasMessageContaining("eventId");
        assertThatThrownBy(() -> service.processRaw(valid.replace("ORDER_COMPLETED", "order_completed")))
                .isInstanceOf(InvalidEventPayloadException.class).hasMessageContaining("eventType");
        assertThatThrownBy(() -> service.processRaw(valid.replace("\"u-1\"", "\"\"")))
                .isInstanceOf(InvalidEventPayloadException.class).hasMessageContaining("userId");
        assertThatThrownBy(() -> service.processRaw(valid.replace("\"u-1\"", "\"" + "u".repeat(65) + "\"")))
                .isInstanceOf(InvalidEventPayloadException.class).hasMessageContaining("userId");
        assertThatThrownBy(() -> service.processRaw(valid.replace(",\"occurredAt\":\"2026-01-15T10:00:00+09:00\"", "")))
                .isInstanceOf(InvalidEventPayloadException.class).hasMessageContaining("occurredAt");
        assertThatThrownBy(() -> service.processRaw(valid.replace("key-e-3", "k".repeat(129))))
                .isInstanceOf(InvalidEventPayloadException.class).hasMessageContaining("idempotencyKey");
    }

    @Test
    void validate_rejectsNullMessage() {
        assertThatThrownBy(() -> service.processMessage(null))
                .isInstanceOf(InvalidEventPayloadException.class)
                .hasMessageContaining("must not be null");
    }

    @Test
    void processMessage_rejectsUnserializableProperties() {
        EventMessage message = new EventMessage("e-4", "SIGNUP", "u-2",
                OffsetDateTime.parse("2026-01-15T10:00:00+09:00"), null, Map.of("bad", new Object()));

        assertThatThrownBy(() -> service.processMessage(message))
                .isInstanceOf(InvalidEventPayloadException.class)
                .hasMessageContaining("properties");
    }
}

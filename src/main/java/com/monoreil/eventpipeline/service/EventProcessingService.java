package com.monoreil.eventpipeline.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.monoreil.eventpipeline.domain.EventMessage;
import com.monoreil.eventpipeline.domain.ProcessingOutcome;
import com.monoreil.eventpipeline.exception.InvalidEventPayloadException;
import com.monoreil.eventpipeline.mapper.EventRecordMapper;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;

/**
 * Kafka 메시지(또는 DLQ 재처리 payload)를 검증하고 원천 테이블(event_record)에 멱등하게 적재한다.
 * event_id 의 UNIQUE 제약으로 중복 메시지를 흡수하므로 몇 번을 재처리해도 결과가 같다.
 */
@Service
public class EventProcessingService {

    private static final Logger log = LoggerFactory.getLogger(EventProcessingService.class);
    private static final Pattern EVENT_TYPE_PATTERN = Pattern.compile("^[A-Z][A-Z0-9_]{0,63}$");
    private static final int MAX_ID_LENGTH = 64;

    private final ObjectMapper objectMapper;
    private final EventRecordMapper eventRecordMapper;
    private final ZoneId aggregationZone;

    public EventProcessingService(ObjectMapper objectMapper,
                                  EventRecordMapper eventRecordMapper,
                                  ZoneId aggregationZone) {
        this.objectMapper = objectMapper;
        this.eventRecordMapper = eventRecordMapper;
        this.aggregationZone = aggregationZone;
    }

    public ProcessingOutcome processRaw(String payload) {
        if (payload == null || payload.isBlank()) {
            throw new InvalidEventPayloadException("Event payload must not be blank");
        }
        EventMessage message;
        try {
            message = objectMapper.readValue(payload, EventMessage.class);
        } catch (Exception e) {
            throw new InvalidEventPayloadException("Malformed event payload: " + e.getMessage(), e);
        }
        validate(message);
        return processMessage(message);
    }

    public ProcessingOutcome processMessage(EventMessage message) {
        validate(message);
        LocalDate eventDate = message.occurredAt().atZoneSameInstant(aggregationZone).toLocalDate();
        String propertiesJson = serializeProperties(message);
        try {
            eventRecordMapper.insert(
                    message.eventId(),
                    message.eventType(),
                    message.userId(),
                    eventDate,
                    message.occurredAt(),
                    propertiesJson);
            return ProcessingOutcome.INSERTED;
        } catch (DuplicateKeyException e) {
            log.debug("Duplicate event ignored eventId={}", message.eventId());
            return ProcessingOutcome.DUPLICATE;
        }
    }

    private String serializeProperties(EventMessage message) {
        if (message.properties() == null) {
            return null;
        }
        try {
            return objectMapper.writeValueAsString(message.properties());
        } catch (Exception e) {
            throw new InvalidEventPayloadException("Event properties are not serializable", e);
        }
    }

    private void validate(EventMessage message) {
        if (message == null) {
            throw new InvalidEventPayloadException("Event message must not be null");
        }
        if (isBlank(message.eventId()) || message.eventId().length() > MAX_ID_LENGTH) {
            throw new InvalidEventPayloadException("eventId must be a non-blank string up to 64 characters");
        }
        if (isBlank(message.eventType()) || !EVENT_TYPE_PATTERN.matcher(message.eventType()).matches()) {
            throw new InvalidEventPayloadException("eventType must match ^[A-Z][A-Z0-9_]{0,63}$");
        }
        if (isBlank(message.userId()) || message.userId().length() > MAX_ID_LENGTH) {
            throw new InvalidEventPayloadException("userId must be a non-blank string up to 64 characters");
        }
        if (message.occurredAt() == null) {
            throw new InvalidEventPayloadException("occurredAt must not be null");
        }
        if (message.idempotencyKey() != null && message.idempotencyKey().length() > 128) {
            throw new InvalidEventPayloadException("idempotencyKey must be at most 128 characters");
        }
    }

    private boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}

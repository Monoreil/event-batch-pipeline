package com.monoreil.eventpipeline.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.monoreil.eventpipeline.config.KafkaProperties;
import com.monoreil.eventpipeline.domain.DlqEvent;
import com.monoreil.eventpipeline.domain.DlqStatus;
import com.monoreil.eventpipeline.domain.ProcessingOutcome;
import com.monoreil.eventpipeline.exception.ConflictException;
import com.monoreil.eventpipeline.exception.InvalidRequestException;
import com.monoreil.eventpipeline.exception.NotFoundException;
import com.monoreil.eventpipeline.mapper.DlqMapper;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.stereotype.Service;

/**
 * DLQ(Dead Letter Queue) 적재·조회·재처리.
 * 장애 메시지는 DB 테이블(event_dlq)에 남겨 운영자가 API 로 조회·재처리하고,
 * 동시에 events.dlq 토픽으로도 발행해 다른 모니터링 소비자가 구독할 수 있게 한다.
 */
@Service
public class DlqService {

    private static final Logger log = LoggerFactory.getLogger(DlqService.class);
    private static final int MAX_ERROR_MESSAGE_LENGTH = 1000;

    private final DlqMapper dlqMapper;
    private final EventProcessingService processingService;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final KafkaProperties kafkaProperties;

    public DlqService(DlqMapper dlqMapper,
                      EventProcessingService processingService,
                      KafkaTemplate<String, String> kafkaTemplate,
                      ObjectMapper objectMapper,
                      KafkaProperties kafkaProperties) {
        this.dlqMapper = dlqMapper;
        this.processingService = processingService;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.kafkaProperties = kafkaProperties;
    }

    /**
     * Consumer 재시도가 모두 실패한 레코드를 DLQ 테이블과 DLQ 토픽에 적재한다.
     * DB 적재가 실패하더라도 토픽 발행은 시도하고, 두 경로 모두 실패해도 원본 오류를 덮지 않도록 예외를 던지지 않는다.
     */
    public DlqEvent capture(ConsumerRecord<?, ?> record, Exception error) {
        String payload = record.value() == null ? "" : String.valueOf(record.value());
        String eventId = truncate(extractField(payload, "eventId"), 64);
        String idempotencyKey = truncate(extractField(payload, "idempotencyKey"), 128);
        String errorMessage = truncate(describe(error), MAX_ERROR_MESSAGE_LENGTH);

        DlqEvent entity = new DlqEvent();
        entity.setEventId(eventId);
        entity.setIdempotencyKey(idempotencyKey);
        entity.setSourceTopic(truncate(record.topic(), 128));
        entity.setSourcePartition(record.partition());
        entity.setSourceOffset(record.offset());
        entity.setPayload(payload);
        entity.setErrorMessage(errorMessage);
        entity.setStatus(DlqStatus.PENDING);
        entity.setRetryCount(0);

        Long dlqId = null;
        try {
            dlqMapper.insert(entity);
            dlqId = entity.getId();
        } catch (Exception dbException) {
            log.error("Failed to persist DLQ record topic={} partition={} offset={}",
                    record.topic(), record.partition(), record.offset(), dbException);
        }

        try {
            publishDlqMessage(dlqId, entity, error);
        } catch (Exception publishException) {
            log.error("Failed to publish DLQ message to topic={} eventId={}",
                    kafkaProperties.topics().dlq(), eventId, publishException);
        }

        log.warn("Event moved to DLQ dlqId={} eventId={} error={}", dlqId, eventId, errorMessage);
        return entity;
    }

    public List<DlqEvent> list(DlqStatus status, int limit) {
        if (limit < 1 || limit > 200) {
            throw new InvalidRequestException("limit must be between 1 and 200");
        }
        return dlqMapper.findAll(status, limit);
    }

    /**
     * DLQ 에 적재된 payload 를 같은 처리 서비스로 즉시 재처리한다.
     * 처리 서비스가 event_id UNIQUE 제약으로 멱등성을 보장하므로 여러 번 눌러도 안전하다.
     */
    public DlqEvent retry(long id) {
        DlqEvent event = dlqMapper.findById(id);
        if (event == null) {
            throw new NotFoundException("DLQ event not found: id=" + id);
        }
        if (event.getStatus() == DlqStatus.RETRIED) {
            throw new ConflictException("DLQ event already retried: id=" + id);
        }
        try {
            ProcessingOutcome outcome = processingService.processRaw(event.getPayload());
            dlqMapper.updateRetryResult(id, DlqStatus.RETRIED, null);
            log.info("DLQ retry succeeded dlqId={} outcome={}", id, outcome);
        } catch (RuntimeException e) {
            String message = truncate(describe(e), MAX_ERROR_MESSAGE_LENGTH);
            dlqMapper.updateRetryResult(id, DlqStatus.FAILED, message);
            log.warn("DLQ retry failed dlqId={} error={}", id, message);
        }
        return dlqMapper.findById(id);
    }

    private void publishDlqMessage(Long dlqId, DlqEvent entity, Exception error) throws Exception {
        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put("dlqId", dlqId);
        envelope.put("eventId", entity.getEventId());
        envelope.put("idempotencyKey", entity.getIdempotencyKey());
        envelope.put("sourceTopic", entity.getSourceTopic());
        envelope.put("sourcePartition", entity.getSourcePartition());
        envelope.put("sourceOffset", entity.getSourceOffset());
        envelope.put("errorType", error == null ? "Unknown" : error.getClass().getSimpleName());
        envelope.put("errorMessage", entity.getErrorMessage());
        envelope.put("payload", entity.getPayload());
        String json = objectMapper.writeValueAsString(envelope);
        kafkaTemplate.send(kafkaProperties.topics().dlq(), entity.getEventId(), json);
    }

    private String extractField(String payload, String fieldName) {
        if (payload == null || payload.isBlank()) {
            return null;
        }
        try {
            JsonNode node = objectMapper.readTree(payload);
            JsonNode value = node.get(fieldName);
            return value == null || value.isNull() ? null : value.asText();
        } catch (Exception e) {
            return null;
        }
    }

    private String describe(Throwable error) {
        if (error == null) {
            return "Unknown error";
        }
        // Kafka 리스너 래퍼(ListenerExecutionFailedException)를 벗겨 실제 애플리케이션 예외를 남긴다.
        Throwable effective = error;
        while (effective instanceof ListenerExecutionFailedException && effective.getCause() != null) {
            effective = effective.getCause();
        }
        String message = effective.getMessage() != null ? effective.getMessage() : error.getMessage();
        return effective.getClass().getSimpleName() + ": " + (message == null ? "" : message);
    }

    private String truncate(String value, int maxLength) {
        if (value == null || value.length() <= maxLength) {
            return value;
        }
        return value.substring(0, maxLength);
    }
}

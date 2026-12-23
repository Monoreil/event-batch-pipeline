package com.monoreil.eventpipeline.service;

import com.monoreil.eventpipeline.domain.EventMessage;
import com.monoreil.eventpipeline.domain.IngestResult;
import com.monoreil.eventpipeline.dto.EventIngestRequest;
import com.monoreil.eventpipeline.exception.InvalidRequestException;
import com.monoreil.eventpipeline.kafka.EventPublisher;
import com.monoreil.eventpipeline.mapper.EventIdempotencyMapper;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;

/**
 * 이벤트 수집 유스케이스.
 *
 * <p>idempotencyKey 를 event_idempotency 테이블의 PK 로 선점(INSERT)해 중복 요청을 차단한다.
 * 의도적으로 메서드 전체를 하나의 트랜잭션으로 묶지 않는다: PostgreSQL 은 트랜잭션 안에서 제약 위반이 나면
 * 이후 쿼리가 모두 실패하므로, PK 충돌을 잡아 다시 조회하는 흐름은 문장 단위(autocommit) 실행이어야 안전하다.
 */
@Service
public class EventIngestionService {

    private static final Logger log = LoggerFactory.getLogger(EventIngestionService.class);
    private static final int MAX_IDEMPOTENCY_KEY_LENGTH = 128;

    private final EventIdempotencyMapper idempotencyMapper;
    private final EventPublisher eventPublisher;

    public EventIngestionService(EventIdempotencyMapper idempotencyMapper, EventPublisher eventPublisher) {
        this.idempotencyMapper = idempotencyMapper;
        this.eventPublisher = eventPublisher;
    }

    public IngestResult ingest(EventIngestRequest request, String headerIdempotencyKey) {
        String idempotencyKey = resolveIdempotencyKey(headerIdempotencyKey, request.idempotencyKey());
        String eventId = UUID.randomUUID().toString();

        try {
            idempotencyMapper.insert(idempotencyKey, eventId);
        } catch (DuplicateKeyException e) {
            String existingEventId = idempotencyMapper.findEventIdByKey(idempotencyKey);
            log.info("Duplicate ingestion request detected idempotencyKey={} existingEventId={}",
                    idempotencyKey, existingEventId);
            return IngestResult.duplicate(existingEventId != null ? existingEventId : eventId, idempotencyKey);
        }

        EventMessage message = new EventMessage(
                eventId,
                request.eventType(),
                request.userId(),
                request.occurredAt(),
                idempotencyKey,
                request.properties());

        try {
            eventPublisher.publish(message);
        } catch (RuntimeException e) {
            // 발행 실패 시 선점한 멱등성 키를 해제해 같은 키로 재시도할 수 있게 한다.
            idempotencyMapper.deleteByIdempotencyKey(idempotencyKey);
            throw e;
        }
        return IngestResult.accepted(eventId, idempotencyKey);
    }

    private String resolveIdempotencyKey(String headerKey, String bodyKey) {
        String key = (headerKey != null && !headerKey.isBlank()) ? headerKey.trim()
                : (bodyKey != null && !bodyKey.isBlank()) ? bodyKey.trim() : null;
        if (key == null) {
            throw new InvalidRequestException("Idempotency-Key header or idempotencyKey field is required");
        }
        if (key.length() > MAX_IDEMPOTENCY_KEY_LENGTH) {
            throw new InvalidRequestException("Idempotency key must be at most 128 characters");
        }
        return key;
    }
}

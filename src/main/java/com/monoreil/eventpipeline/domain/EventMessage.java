package com.monoreil.eventpipeline.domain;

import java.time.OffsetDateTime;
import java.util.Map;

/**
 * 수집 API → Kafka → Consumer 로 전달되는 이벤트 메시지.
 */
public record EventMessage(
        String eventId,
        String eventType,
        String userId,
        OffsetDateTime occurredAt,
        String idempotencyKey,
        Map<String, Object> properties
) {
}

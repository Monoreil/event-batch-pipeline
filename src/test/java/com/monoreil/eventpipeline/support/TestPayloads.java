package com.monoreil.eventpipeline.support;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

/**
 * 단위 테스트용 ObjectMapper/JSON 문자열 헬퍼.
 */
public final class TestPayloads {

    private TestPayloads() {
    }

    public static ObjectMapper objectMapper() {
        return JsonMapper.builder()
                .addModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .build();
    }

    public static String validEventJson(String eventId, String eventType, String userId, String occurredAt) {
        return """
                {"eventId":"%s","eventType":"%s","userId":"%s","occurredAt":"%s","idempotencyKey":"key-%s","properties":{"amount":1000}}
                """.formatted(eventId, eventType, userId, occurredAt, eventId).trim();
    }
}

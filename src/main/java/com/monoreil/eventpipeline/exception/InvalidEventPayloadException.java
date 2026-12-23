package com.monoreil.eventpipeline.exception;

/**
 * Kafka 로 들어온 이벤트 payload 자체가 유효하지 않은 경우. 재시도해도 성공할 수 없으므로 즉시 DLQ 로 보낸다.
 */
public class InvalidEventPayloadException extends RuntimeException {

    public InvalidEventPayloadException(String message) {
        super(message);
    }

    public InvalidEventPayloadException(String message, Throwable cause) {
        super(message, cause);
    }
}

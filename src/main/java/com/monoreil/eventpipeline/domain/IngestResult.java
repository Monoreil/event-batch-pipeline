package com.monoreil.eventpipeline.domain;

public record IngestResult(IngestStatus status, String eventId, String idempotencyKey) {

    public static IngestResult accepted(String eventId, String idempotencyKey) {
        return new IngestResult(IngestStatus.ACCEPTED, eventId, idempotencyKey);
    }

    public static IngestResult duplicate(String eventId, String idempotencyKey) {
        return new IngestResult(IngestStatus.DUPLICATE, eventId, idempotencyKey);
    }
}

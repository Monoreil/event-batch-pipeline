package com.monoreil.eventpipeline.dto;

public record EventIngestResponse(String eventId, String status, String idempotencyKey) {
}

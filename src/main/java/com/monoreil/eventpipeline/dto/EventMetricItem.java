package com.monoreil.eventpipeline.dto;

public record EventMetricItem(String eventType, long totalCount, long uniqueUsers) {
}

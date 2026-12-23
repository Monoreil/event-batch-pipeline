package com.monoreil.eventpipeline.dto;

import java.time.LocalDate;
import java.util.List;

public record DailyMetricsResponse(
        LocalDate date,
        List<EventMetricItem> metrics,
        long totalCount,
        long totalUniqueUsers
) {
}

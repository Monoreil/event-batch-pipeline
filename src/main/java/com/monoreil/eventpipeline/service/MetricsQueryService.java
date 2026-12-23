package com.monoreil.eventpipeline.service;

import com.monoreil.eventpipeline.dto.DailyMetricsResponse;
import com.monoreil.eventpipeline.dto.EventMetricItem;
import com.monoreil.eventpipeline.mapper.EventAggregationMapper;
import java.time.LocalDate;
import java.util.List;
import org.springframework.stereotype.Service;

@Service
public class MetricsQueryService {

    private final EventAggregationMapper aggregationMapper;

    public MetricsQueryService(EventAggregationMapper aggregationMapper) {
        this.aggregationMapper = aggregationMapper;
    }

    public DailyMetricsResponse getDailyMetrics(LocalDate date) {
        List<EventMetricItem> items = aggregationMapper.selectDailyMetrics(date).stream()
                .map(row -> new EventMetricItem(row.getEventType(), row.getTotalCount(), row.getUniqueUsers()))
                .toList();
        long totalCount = items.stream().mapToLong(EventMetricItem::totalCount).sum();
        long totalUniqueUsers = aggregationMapper.selectTotalUniqueUsers(date);
        return new DailyMetricsResponse(date, items, totalCount, totalUniqueUsers);
    }
}

package com.monoreil.eventpipeline.mapper;

import com.monoreil.eventpipeline.domain.EventMetricRow;
import java.time.LocalDate;
import java.util.List;
import org.apache.ibatis.annotations.Param;

public interface EventAggregationMapper {

    List<String> selectDistinctEventTypes(@Param("date") LocalDate date);

    EventMetricRow selectMetricForEventType(@Param("date") LocalDate date, @Param("eventType") String eventType);

    long selectTotalUniqueUsers(@Param("date") LocalDate date);

    List<EventMetricRow> selectDailyMetrics(@Param("date") LocalDate date);

    int upsertDailyMetric(EventMetricRow row);
}

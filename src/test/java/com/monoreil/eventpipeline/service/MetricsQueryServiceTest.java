package com.monoreil.eventpipeline.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

import com.monoreil.eventpipeline.domain.EventMetricRow;
import com.monoreil.eventpipeline.dto.DailyMetricsResponse;
import com.monoreil.eventpipeline.mapper.EventAggregationMapper;
import java.time.LocalDate;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class MetricsQueryServiceTest {

    @Mock
    private EventAggregationMapper aggregationMapper;

    @InjectMocks
    private MetricsQueryService service;

    @Test
    void getDailyMetrics_mapsRowsAndSumsTotals() {
        LocalDate date = LocalDate.of(2026, 1, 15);
        when(aggregationMapper.selectDailyMetrics(date)).thenReturn(List.of(
                new EventMetricRow(date, "ORDER_COMPLETED", 3, 2),
                new EventMetricRow(date, "PAGE_VIEW", 5, 3)));
        when(aggregationMapper.selectTotalUniqueUsers(date)).thenReturn(4L);

        DailyMetricsResponse response = service.getDailyMetrics(date);

        assertThat(response.date()).isEqualTo(date);
        assertThat(response.metrics()).hasSize(2);
        assertThat(response.metrics().get(0).eventType()).isEqualTo("ORDER_COMPLETED");
        assertThat(response.metrics().get(0).totalCount()).isEqualTo(3);
        assertThat(response.metrics().get(0).uniqueUsers()).isEqualTo(2);
        assertThat(response.totalCount()).isEqualTo(8);
        assertThat(response.totalUniqueUsers()).isEqualTo(4);
    }

    @Test
    void getDailyMetrics_emptyDateReturnsZeros() {
        LocalDate date = LocalDate.of(2026, 1, 16);
        when(aggregationMapper.selectDailyMetrics(date)).thenReturn(List.of());
        when(aggregationMapper.selectTotalUniqueUsers(date)).thenReturn(0L);

        DailyMetricsResponse response = service.getDailyMetrics(date);

        assertThat(response.metrics()).isEmpty();
        assertThat(response.totalCount()).isZero();
        assertThat(response.totalUniqueUsers()).isZero();
    }
}

package com.monoreil.eventpipeline.batch;

import com.monoreil.eventpipeline.domain.EventMetricRow;
import com.monoreil.eventpipeline.mapper.EventAggregationMapper;
import org.springframework.batch.item.Chunk;
import org.springframework.batch.item.ItemWriter;
import org.springframework.stereotype.Component;

/**
 * (metric_date, event_type) 기준 UPSERT 로 쓴다. 같은 일자를 몇 번 재실행해도 결과가 누적되지 않는다.
 */
@Component
public class DailyMetricWriter implements ItemWriter<EventMetricRow> {

    private final EventAggregationMapper aggregationMapper;

    public DailyMetricWriter(EventAggregationMapper aggregationMapper) {
        this.aggregationMapper = aggregationMapper;
    }

    @Override
    public void write(Chunk<? extends EventMetricRow> chunk) {
        for (EventMetricRow row : chunk.getItems()) {
            aggregationMapper.upsertDailyMetric(row);
        }
    }
}

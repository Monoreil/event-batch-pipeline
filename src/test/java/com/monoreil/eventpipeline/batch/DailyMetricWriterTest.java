package com.monoreil.eventpipeline.batch;

import static org.mockito.Mockito.verify;

import com.monoreil.eventpipeline.domain.EventMetricRow;
import com.monoreil.eventpipeline.mapper.EventAggregationMapper;
import java.time.LocalDate;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.batch.item.Chunk;

@ExtendWith(MockitoExtension.class)
class DailyMetricWriterTest {

    @Mock
    private EventAggregationMapper aggregationMapper;

    @InjectMocks
    private DailyMetricWriter writer;

    @Test
    void write_upsertsEachRow() {
        LocalDate date = LocalDate.of(2026, 1, 15);
        EventMetricRow first = new EventMetricRow(date, "ORDER_COMPLETED", 3, 2);
        EventMetricRow second = new EventMetricRow(date, "PAGE_VIEW", 1, 1);

        writer.write(new Chunk<>(List.of(first, second)));

        verify(aggregationMapper).upsertDailyMetric(first);
        verify(aggregationMapper).upsertDailyMetric(second);
    }
}

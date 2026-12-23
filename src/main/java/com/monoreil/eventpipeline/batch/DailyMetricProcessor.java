package com.monoreil.eventpipeline.batch;

import com.monoreil.eventpipeline.domain.EventMetricRow;
import com.monoreil.eventpipeline.mapper.EventAggregationMapper;
import java.time.LocalDate;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.annotation.BeforeStep;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.stereotype.Component;

@Component
public class DailyMetricProcessor implements ItemProcessor<String, EventMetricRow> {

    private final EventAggregationMapper aggregationMapper;
    private LocalDate date;

    public DailyMetricProcessor(EventAggregationMapper aggregationMapper) {
        this.aggregationMapper = aggregationMapper;
    }

    @BeforeStep
    public void beforeStep(StepExecution stepExecution) {
        String dateParam = stepExecution.getJobParameters().getString(DailyAggregationJobConfig.DATE_PARAM);
        if (dateParam == null || dateParam.isBlank()) {
            throw new IllegalStateException("Job parameter 'date' is required");
        }
        this.date = LocalDate.parse(dateParam);
    }

    @Override
    public EventMetricRow process(String eventType) {
        if (eventType == null) {
            throw new IllegalArgumentException("eventType must not be null");
        }
        EventMetricRow row = aggregationMapper.selectMetricForEventType(date, eventType);
        if (row == null) {
            return null;
        }
        row.setMetricDate(date);
        row.setEventType(eventType);
        return row;
    }
}

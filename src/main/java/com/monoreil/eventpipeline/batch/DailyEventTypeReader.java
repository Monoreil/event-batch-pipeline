package com.monoreil.eventpipeline.batch;

import com.monoreil.eventpipeline.mapper.EventAggregationMapper;
import java.time.LocalDate;
import java.util.Iterator;
import java.util.List;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.annotation.BeforeStep;
import org.springframework.batch.item.ItemReader;
import org.springframework.stereotype.Component;

/**
 * Job 파라미터 date 에 해당하는 event_type 목록을 하나씩 내보내는 Reader.
 * Step 시작 시점(beforeStep)에 상태를 초기화하므로 Job 을 여러 번 실행해도 안전하다.
 */
@Component
public class DailyEventTypeReader implements ItemReader<String> {

    private final EventAggregationMapper aggregationMapper;
    private LocalDate date;
    private Iterator<String> iterator;

    public DailyEventTypeReader(EventAggregationMapper aggregationMapper) {
        this.aggregationMapper = aggregationMapper;
    }

    @BeforeStep
    public void beforeStep(StepExecution stepExecution) {
        String dateParam = stepExecution.getJobParameters().getString(DailyAggregationJobConfig.DATE_PARAM);
        if (dateParam == null || dateParam.isBlank()) {
            throw new IllegalStateException("Job parameter 'date' is required");
        }
        this.date = LocalDate.parse(dateParam);
        this.iterator = null;
    }

    @Override
    public String read() {
        if (iterator == null) {
            List<String> eventTypes = aggregationMapper.selectDistinctEventTypes(date);
            iterator = eventTypes.iterator();
        }
        return iterator.hasNext() ? iterator.next() : null;
    }
}

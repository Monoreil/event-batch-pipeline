package com.monoreil.eventpipeline.batch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;

import com.monoreil.eventpipeline.domain.EventMetricRow;
import com.monoreil.eventpipeline.mapper.EventAggregationMapper;
import java.time.LocalDate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobInstance;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.StepExecution;

@ExtendWith(MockitoExtension.class)
class DailyMetricProcessorTest {

    @Mock
    private EventAggregationMapper aggregationMapper;

    private StepExecution stepExecution(String date) {
        JobParameters parameters = date == null
                ? new JobParameters()
                : new JobParametersBuilder().addString("date", date).toJobParameters();
        JobExecution jobExecution = new JobExecution(new JobInstance(1L, "dailyAggregationJob"), parameters);
        return new StepExecution("dailyAggregationStep", jobExecution);
    }

    @Test
    void process_enrichesRowWithDateAndEventType() {
        LocalDate date = LocalDate.of(2026, 1, 15);
        when(aggregationMapper.selectMetricForEventType(date, "ORDER_COMPLETED"))
                .thenReturn(new EventMetricRow(null, null, 3, 2));
        DailyMetricProcessor processor = new DailyMetricProcessor(aggregationMapper);
        processor.beforeStep(stepExecution("2026-01-15"));

        EventMetricRow result = processor.process("ORDER_COMPLETED");

        assertThat(result.getMetricDate()).isEqualTo(date);
        assertThat(result.getEventType()).isEqualTo("ORDER_COMPLETED");
        assertThat(result.getTotalCount()).isEqualTo(3);
        assertThat(result.getUniqueUsers()).isEqualTo(2);
    }

    @Test
    void process_returnsNullWhenNoRows() {
        LocalDate date = LocalDate.of(2026, 1, 15);
        when(aggregationMapper.selectMetricForEventType(date, "GONE")).thenReturn(null);
        DailyMetricProcessor processor = new DailyMetricProcessor(aggregationMapper);
        processor.beforeStep(stepExecution("2026-01-15"));

        assertThat(processor.process("GONE")).isNull();
    }

    @Test
    void process_nullEventTypeIsRejected() {
        DailyMetricProcessor processor = new DailyMetricProcessor(aggregationMapper);
        processor.beforeStep(stepExecution("2026-01-15"));

        assertThatThrownBy(() -> processor.process(null)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void beforeStep_missingDateFailsFast() {
        DailyMetricProcessor processor = new DailyMetricProcessor(aggregationMapper);

        assertThatThrownBy(() -> processor.beforeStep(stepExecution(null)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("date");
    }
}

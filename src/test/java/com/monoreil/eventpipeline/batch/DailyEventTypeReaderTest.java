package com.monoreil.eventpipeline.batch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;

import com.monoreil.eventpipeline.mapper.EventAggregationMapper;
import java.time.LocalDate;
import java.util.List;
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
class DailyEventTypeReaderTest {

    @Mock
    private EventAggregationMapper aggregationMapper;

    private StepExecution stepExecution(String date) {
        JobParameters parameters = date == null
                ? new JobParameters()
                : new JobParametersBuilder().addString("date", date).toJobParameters();
        JobInstance jobInstance = new JobInstance(1L, "dailyAggregationJob");
        JobExecution jobExecution = new JobExecution(jobInstance, parameters);
        return new StepExecution("dailyAggregationStep", jobExecution);
    }

    @Test
    void readsAllEventTypesThenReturnsNull() {
        when(aggregationMapper.selectDistinctEventTypes(LocalDate.of(2026, 1, 15)))
                .thenReturn(List.of("ORDER_COMPLETED", "PAGE_VIEW"));
        DailyEventTypeReader reader = new DailyEventTypeReader(aggregationMapper);

        reader.beforeStep(stepExecution("2026-01-15"));

        assertThat(reader.read()).isEqualTo("ORDER_COMPLETED");
        assertThat(reader.read()).isEqualTo("PAGE_VIEW");
        assertThat(reader.read()).isNull();
    }

    @Test
    void beforeStepResetsIteratorBetweenRuns() {
        when(aggregationMapper.selectDistinctEventTypes(LocalDate.of(2026, 1, 15))).thenReturn(List.of("A"));
        when(aggregationMapper.selectDistinctEventTypes(LocalDate.of(2026, 1, 16))).thenReturn(List.of());
        DailyEventTypeReader reader = new DailyEventTypeReader(aggregationMapper);

        reader.beforeStep(stepExecution("2026-01-15"));
        assertThat(reader.read()).isEqualTo("A");
        assertThat(reader.read()).isNull();

        reader.beforeStep(stepExecution("2026-01-16"));
        assertThat(reader.read()).isNull();
    }

    @Test
    void missingDateParameterFailsFast() {
        DailyEventTypeReader reader = new DailyEventTypeReader(aggregationMapper);

        assertThatThrownBy(() -> reader.beforeStep(stepExecution(null)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("date");
    }
}

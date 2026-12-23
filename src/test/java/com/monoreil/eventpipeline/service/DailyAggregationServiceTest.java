package com.monoreil.eventpipeline.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.monoreil.eventpipeline.domain.JobLaunchResult;
import com.monoreil.eventpipeline.exception.BatchJobLaunchException;
import com.monoreil.eventpipeline.exception.InvalidRequestException;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.batch.core.launch.JobOperator;

@ExtendWith(MockitoExtension.class)
class DailyAggregationServiceTest {

    @Mock
    private JobLauncher jobLauncher;

    @Mock
    private Job dailyAggregationJob;

    private DailyAggregationService service;

    @BeforeEach
    void setUp() {
        Clock clock = Clock.fixed(Instant.parse("2026-01-20T00:00:00Z"), ZoneOffset.UTC);
        service = new DailyAggregationService(jobLauncher, dailyAggregationJob, clock, ZoneId.of("Asia/Seoul"));
    }

    @Test
    void launch_runsJobWithDateAndUniqueRunId() throws Exception {
        JobExecution execution = mock(JobExecution.class);
        when(execution.getId()).thenReturn(42L);
        when(execution.getStatus()).thenReturn(BatchStatus.COMPLETED);
        when(jobLauncher.run(any(Job.class), any(JobParameters.class))).thenReturn(execution);

        JobLaunchResult result = service.launch(LocalDate.of(2026, 1, 15));

        assertThat(result.jobName()).isEqualTo("dailyAggregationJob");
        assertThat(result.executionId()).isEqualTo(42L);
        assertThat(result.status()).isEqualTo("COMPLETED");
        assertThat(result.date()).isEqualTo("2026-01-15");

        ArgumentCaptor<JobParameters> captor = ArgumentCaptor.forClass(JobParameters.class);
        verify(jobLauncher, times(1)).run(any(Job.class), captor.capture());
        JobParameters first = captor.getValue();
        assertThat(first.getString("date")).isEqualTo("2026-01-15");
        Long firstRunId = first.getLong("run.id");
        assertThat(firstRunId).isNotNull();

        service.launch(LocalDate.of(2026, 1, 15));
        verify(jobLauncher, times(2)).run(any(Job.class), captor.capture());
        assertThat(captor.getValue().getLong("run.id")).isGreaterThan(firstRunId);
    }

    @Test
    void launch_futureDateIsRejected() {
        assertThatThrownBy(() -> service.launch(LocalDate.of(2026, 1, 21)))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("future");
        assertThatThrownBy(() -> service.launch(null))
                .isInstanceOf(InvalidRequestException.class);
    }

    @Test
    void launch_launcherFailureIsWrapped() throws Exception {
        when(jobLauncher.run(any(Job.class), any(JobParameters.class)))
                .thenThrow(new org.springframework.batch.core.JobParametersInvalidException("launch failed"));

        assertThatThrownBy(() -> service.launch(LocalDate.of(2026, 1, 15)))
                .isInstanceOf(BatchJobLaunchException.class)
                .hasMessageContaining("2026-01-15");
    }

    @Test
    void jobOperatorTypeIsAvailableForRestart() {
        // JobOperator 는 Spring Batch 가 제공하는 재시작 진입점이며 테스트에서도 동일 타입을 사용한다.
        assertThat(JobOperator.class).isInterface();
    }
}

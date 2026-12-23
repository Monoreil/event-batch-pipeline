package com.monoreil.eventpipeline.service;

import com.monoreil.eventpipeline.batch.DailyAggregationJobConfig;
import com.monoreil.eventpipeline.domain.JobLaunchResult;
import com.monoreil.eventpipeline.exception.BatchJobLaunchException;
import com.monoreil.eventpipeline.exception.InvalidRequestException;
import java.time.Clock;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.stereotype.Service;

/**
 * 일자별 집계 배치 실행 진입점. API/스케줄러 어느 쪽에서 불려도 동일한 Job 파라미터 규약(date + run.id)을 사용한다.
 */
@Service
public class DailyAggregationService {

    private final JobLauncher jobLauncher;
    private final Job dailyAggregationJob;
    private final Clock clock;
    private final ZoneId aggregationZone;
    private final AtomicLong runIdSequence = new AtomicLong(System.currentTimeMillis());

    public DailyAggregationService(JobLauncher jobLauncher,
                                   Job dailyAggregationJob,
                                   Clock clock,
                                   ZoneId aggregationZone) {
        this.jobLauncher = jobLauncher;
        this.dailyAggregationJob = dailyAggregationJob;
        this.clock = clock;
        this.aggregationZone = aggregationZone;
    }

    public JobLaunchResult launch(LocalDate date) {
        if (date == null) {
            throw new InvalidRequestException("date must not be null");
        }
        LocalDate today = LocalDate.now(clock.withZone(aggregationZone));
        if (date.isAfter(today)) {
            throw new InvalidRequestException("Aggregation date must not be in the future: " + date);
        }
        JobParameters parameters = new JobParametersBuilder()
                .addString(DailyAggregationJobConfig.DATE_PARAM, date.toString())
                .addLong(DailyAggregationJobConfig.RUN_ID_PARAM, runIdSequence.incrementAndGet())
                .toJobParameters();
        try {
            JobExecution execution = jobLauncher.run(dailyAggregationJob, parameters);
            JobLaunchResult result = new JobLaunchResult(
                    DailyAggregationJobConfig.JOB_NAME,
                    execution.getId(),
                    execution.getStatus().name(),
                    date.toString());
            return result;
        } catch (Exception e) {
            throw new BatchJobLaunchException("Failed to launch daily aggregation job for " + date, e);
        }
    }
}

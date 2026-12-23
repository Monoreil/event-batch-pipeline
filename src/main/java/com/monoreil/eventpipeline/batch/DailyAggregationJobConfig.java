package com.monoreil.eventpipeline.batch;

import com.monoreil.eventpipeline.domain.EventMetricRow;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * 일자별 이벤트 타입 집계 Job.
 *
 * <p>Reader 가 대상 일자에 존재하는 event_type 목록을 읽고, Processor 가 타입별 건수/고유 사용자 수를 계산하며,
 * Writer 가 (metric_date, event_type) PK 로 UPSERT 한다. 타입 단위 Chunk 라 재실행·재시작이 항상 멱등하다.
 */
@Configuration
public class DailyAggregationJobConfig {

    public static final String JOB_NAME = "dailyAggregationJob";
    public static final String STEP_NAME = "dailyAggregationStep";
    public static final String DATE_PARAM = "date";
    public static final String RUN_ID_PARAM = "run.id";

    @Bean
    public Job dailyAggregationJob(JobRepository jobRepository, Step dailyAggregationStep) {
        return new JobBuilder(JOB_NAME, jobRepository)
                .start(dailyAggregationStep)
                .build();
    }

    @Bean
    public Step dailyAggregationStep(JobRepository jobRepository,
                                     PlatformTransactionManager transactionManager,
                                     DailyEventTypeReader reader,
                                     DailyMetricProcessor processor,
                                     DailyMetricWriter writer,
                                     @Value("${app.batch.chunk-size:100}") int chunkSize) {
        return new StepBuilder(STEP_NAME, jobRepository)
                .<String, EventMetricRow>chunk(chunkSize, transactionManager)
                .reader(reader)
                .processor(processor)
                .writer(writer)
                .build();
    }
}

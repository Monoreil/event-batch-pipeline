package com.monoreil.eventpipeline.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

import com.monoreil.eventpipeline.batch.DailyMetricWriter;
import com.monoreil.eventpipeline.domain.EventMetricRow;
import com.monoreil.eventpipeline.domain.JobLaunchResult;
import com.monoreil.eventpipeline.mapper.EventAggregationMapper;
import com.monoreil.eventpipeline.service.DailyAggregationService;
import java.sql.Date;
import java.time.LocalDate;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.explore.JobExplorer;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.batch.item.Chunk;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

@SpringBootTest
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 3, topics = {"events.raw", "events.dlq"})
class BatchJobIntegrationTest {

    @Autowired
    private DailyAggregationService aggregationService;

    @Autowired
    private EventAggregationMapper aggregationMapper;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private JobExplorer jobExplorer;

    @Autowired
    private JobOperator jobOperator;

    @MockitoSpyBean
    private DailyMetricWriter writerSpy;

    private void insertEvent(String eventId, String eventType, String userId, LocalDate date) {
        jdbcTemplate.update(
                "INSERT INTO event_record (event_id, event_type, user_id, event_date, occurred_at) "
                        + "VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)",
                eventId, eventType, userId, Date.valueOf(date));
    }

    private long countMetricRows(LocalDate date) {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM daily_event_metric WHERE metric_date = ?", Long.class, Date.valueOf(date));
        return count == null ? 0 : count;
    }

    @Test
    void jobAggregatesByDateAndEventTypeAndRerunIsIdempotent() {
        LocalDate date = LocalDate.of(2026, 2, 10);
        LocalDate otherDate = LocalDate.of(2026, 2, 11);
        insertEvent("agg-1", "ORDER_COMPLETED", "u-1", date);
        insertEvent("agg-2", "ORDER_COMPLETED", "u-2", date);
        insertEvent("agg-3", "ORDER_COMPLETED", "u-1", date);
        insertEvent("agg-4", "PAGE_VIEW", "u-1", date);
        insertEvent("agg-5", "ORDER_COMPLETED", "u-9", otherDate);

        JobLaunchResult first = aggregationService.launch(date);

        assertThat(first.status()).isEqualTo("COMPLETED");
        List<EventMetricRow> metrics = aggregationMapper.selectDailyMetrics(date);
        assertThat(metrics).hasSize(2);
        assertThat(metrics.get(0).getEventType()).isEqualTo("ORDER_COMPLETED");
        assertThat(metrics.get(0).getTotalCount()).isEqualTo(3);
        assertThat(metrics.get(0).getUniqueUsers()).isEqualTo(2);
        assertThat(metrics.get(1).getEventType()).isEqualTo("PAGE_VIEW");
        assertThat(metrics.get(1).getTotalCount()).isEqualTo(1);
        assertThat(metrics.get(1).getUniqueUsers()).isEqualTo(1);
        assertThat(aggregationMapper.selectTotalUniqueUsers(date)).isEqualTo(2);
        // 다른 날짜 데이터는 섞이지 않는다
        assertThat(countMetricRows(otherDate)).isZero();

        // 원천에 이벤트가 추가된 뒤 같은 날짜를 재실행해도 누적되지 않고 덮어쓴다(UPSERT)
        insertEvent("agg-6", "ORDER_COMPLETED", "u-3", date);
        JobLaunchResult rerun = aggregationService.launch(date);

        assertThat(rerun.status()).isEqualTo("COMPLETED");
        assertThat(rerun.executionId()).isNotEqualTo(first.executionId());
        List<EventMetricRow> updated = aggregationMapper.selectDailyMetrics(date);
        assertThat(updated).hasSize(2);
        assertThat(updated.get(0).getTotalCount()).isEqualTo(4);
        assertThat(updated.get(0).getUniqueUsers()).isEqualTo(3);
        assertThat(countMetricRows(date)).isEqualTo(2);

        // 이벤트가 없는 날짜도 정상 완료
        JobLaunchResult empty = aggregationService.launch(LocalDate.of(2026, 3, 1));
        assertThat(empty.status()).isEqualTo("COMPLETED");
        assertThat(aggregationMapper.selectDailyMetrics(LocalDate.of(2026, 3, 1))).isEmpty();
    }

    @Test
    void failedStepRollsBackAndCanBeRestartedSafely() throws Exception {
        LocalDate date = LocalDate.of(2026, 2, 15);
        insertEvent("fail-1", "B_EVENT", "u-1", date);
        insertEvent("fail-2", "B_EVENT", "u-2", date);
        insertEvent("fail-3", "A_EVENT", "u-1", date);

        // 첫 실행의 Writer 가 일부 upsert 후 실패하도록 시뮬레이션
        doAnswer(invocation -> {
            Chunk<? extends EventMetricRow> chunk = invocation.getArgument(0);
            EventMetricRow firstItem = chunk.getItems().iterator().next();
            aggregationMapper.upsertDailyMetric(firstItem);
            throw new RuntimeException("simulated write failure");
        }).doCallRealMethod().when(writerSpy).write(any());

        JobLaunchResult failed = aggregationService.launch(date);

        assertThat(failed.status()).isEqualTo("FAILED");
        // Chunk 트랜잭션이 롤백되어 부분 적재가 남지 않는다
        assertThat(countMetricRows(date)).isZero();

        // 같은 JobInstance 를 재시작하면 이어서 완료되고 결과는 정확하다
        long restartedExecutionId = jobOperator.restart(failed.executionId());
        JobExecution restarted = jobExplorer.getJobExecution(restartedExecutionId);
        JobExecution original = jobExplorer.getJobExecution(failed.executionId());

        assertThat(restarted.getStatus()).isEqualTo(BatchStatus.COMPLETED);
        assertThat(restarted.getJobInstance().getInstanceId())
                .isEqualTo(original.getJobInstance().getInstanceId());
        assertThat(original.getStatus()).isEqualTo(BatchStatus.FAILED);

        List<EventMetricRow> metrics = aggregationMapper.selectDailyMetrics(date);
        assertThat(metrics).hasSize(2);
        assertThat(metrics.get(0).getEventType()).isEqualTo("A_EVENT");
        assertThat(metrics.get(0).getTotalCount()).isEqualTo(1);
        assertThat(metrics.get(1).getEventType()).isEqualTo("B_EVENT");
        assertThat(metrics.get(1).getTotalCount()).isEqualTo(2);
        assertThat(metrics.get(1).getUniqueUsers()).isEqualTo(2);
        assertThat(countMetricRows(date)).isEqualTo(2);
    }
}

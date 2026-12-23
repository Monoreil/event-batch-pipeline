package com.monoreil.eventpipeline.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;

import com.monoreil.eventpipeline.service.EventProcessingService;
import com.monoreil.eventpipeline.support.Await;
import com.monoreil.eventpipeline.support.TestPayloads;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

/**
 * Consumer 재시도 정책 검증:
 * - 일시적 오류는 backoff 간격으로 재시도 후 성공하면 정상 적재
 * - 재시도를 모두 소진하면 DLQ 테이블에 적재
 * - 재시도해도 소용없는 payload 검증 오류(InvalidEventPayloadException)는 즉시 DLQ
 */
@SpringBootTest
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 3, topics = {"events.raw", "events.dlq"})
class KafkaRetryAndDlqIntegrationTest {

    @MockitoSpyBean
    private EventProcessingService processingService;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private long countEvents(String eventId) {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM event_record WHERE event_id = ?", Long.class, eventId);
        return count == null ? 0 : count;
    }

    private long countDlq(String eventId) {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM event_dlq WHERE event_id = ?", Long.class, eventId);
        return count == null ? 0 : count;
    }

    @Test
    void transientFailuresAreRetriedAndSucceedOnThirdAttempt() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        doAnswer(invocation -> {
            String payload = invocation.getArgument(0);
            if (payload != null && payload.contains("FLAKY_EVENT")) {
                if (attempts.incrementAndGet() < 3) {
                    throw new IllegalStateException("transient db failure");
                }
            }
            return invocation.callRealMethod();
        }).when(processingService).processRaw(anyString());

        String payload = TestPayloads.validEventJson("flaky-1", "FLAKY_EVENT", "u-1", "2026-01-15T10:00:00+09:00");
        kafkaTemplate.send("events.raw", "flaky-1", payload).get(5, TimeUnit.SECONDS);

        Await.until("flaky event eventually inserted", () -> countEvents("flaky-1") == 1);
        assertThat(attempts.get()).isEqualTo(3);
        assertThat(countDlq("flaky-1")).isZero();
    }

    @Test
    void persistentFailureIsRetriedUpToMaxAttemptsThenMovedToDlq() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        doAnswer(invocation -> {
            String payload = invocation.getArgument(0);
            if (payload != null && payload.contains("ALWAYS_FAIL")) {
                attempts.incrementAndGet();
                throw new IllegalStateException("database unavailable");
            }
            return invocation.callRealMethod();
        }).when(processingService).processRaw(anyString());

        String payload = TestPayloads.validEventJson("always-fail-1", "ALWAYS_FAIL", "u-1", "2026-01-15T10:00:00+09:00");
        kafkaTemplate.send("events.raw", "always-fail-1", payload).get(5, TimeUnit.SECONDS);

        Await.until("persistent failure lands in DLQ", () -> countDlq("always-fail-1") == 1);
        assertThat(attempts.get()).isEqualTo(3);
        assertThat(countEvents("always-fail-1")).isZero();

        String status = jdbcTemplate.queryForObject(
                "SELECT status FROM event_dlq WHERE event_id = 'always-fail-1'", String.class);
        String errorMessage = jdbcTemplate.queryForObject(
                "SELECT error_message FROM event_dlq WHERE event_id = 'always-fail-1'", String.class);
        assertThat(status).isEqualTo("PENDING");
        assertThat(errorMessage).contains("IllegalStateException").contains("database unavailable");
    }

    @Test
    void invalidPayloadIsNotRetriedAndGoesToDlqImmediately() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        doAnswer(invocation -> {
            attempts.incrementAndGet();
            return invocation.callRealMethod();
        }).when(processingService).processRaw(anyString());

        kafkaTemplate.send("events.raw", "poison-key-2", "{broken-json-2").get(5, TimeUnit.SECONDS);

        Await.until("invalid payload lands in DLQ",
                () -> jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM event_dlq WHERE payload = '{broken-json-2'", Long.class) == 1);
        // 재시도 없이 1회만 시도해 DLQ 로 이동
        assertThat(attempts.get()).isEqualTo(1);
        String errorMessage = jdbcTemplate.queryForObject(
                "SELECT error_message FROM event_dlq WHERE payload = '{broken-json-2'", String.class);
        assertThat(errorMessage).contains("InvalidEventPayloadException").contains("Malformed event payload");
    }
}

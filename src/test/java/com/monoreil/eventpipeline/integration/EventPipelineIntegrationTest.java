package com.monoreil.eventpipeline.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.monoreil.eventpipeline.domain.DlqEvent;
import com.monoreil.eventpipeline.mapper.DlqMapper;
import com.monoreil.eventpipeline.support.Await;
import com.monoreil.eventpipeline.support.TestPayloads;
import java.sql.Date;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 3, topics = {"events.raw", "events.dlq"})
class EventPipelineIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private DlqMapper dlqMapper;

    private String fetchToken() throws Exception {
        MvcResult result = mockMvc.perform(post("/api/v1/auth/token")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"clientId\":\"test-client\",\"clientSecret\":\"test-secret\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tokenType").value("Bearer"))
                .andReturn();
        JsonNode json = objectMapper.readTree(result.getResponse().getContentAsString());
        return json.get("accessToken").asText();
    }

    private long countEvents(String eventId) {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM event_record WHERE event_id = ?", Long.class, eventId);
        return count == null ? 0 : count;
    }

    private long countEventsOnDate(String date) {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM event_record WHERE event_date = ?", Long.class, Date.valueOf(date));
        return count == null ? 0 : count;
    }

    @Test
    void endToEnd_ingestDedupConsumeAggregateAndQueryMetrics() throws Exception {
        String token = fetchToken();

        // 1. 인증 없이 보호 API 접근 시 401 + 표준 오류 포맷
        mockMvc.perform(get("/api/v1/metrics/daily").param("date", "2026-01-15"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("UNAUTHORIZED"))
                .andExpect(header().string("X-Correlation-Id", not(emptyOrNullString())));

        // 2. 잘못된 토큰은 INVALID_TOKEN
        mockMvc.perform(get("/api/v1/metrics/daily").param("date", "2026-01-15")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer broken-token"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("INVALID_TOKEN"));

        // 3. Correlation ID 전파 확인
        mockMvc.perform(get("/api/v1/metrics/daily").param("date", "2026-01-15")
                        .header("X-Correlation-Id", "corr-it-1"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string("X-Correlation-Id", "corr-it-1"))
                .andExpect(jsonPath("$.traceId").value("corr-it-1"));

        // 4. 이벤트 수집: 첫 요청 202 ACCEPTED, 같은 멱등성 키 재요청 200 DUPLICATE
        String orderBody = "{\"eventType\":\"ORDER_COMPLETED\",\"userId\":\"u-1\","
                + "\"occurredAt\":\"2026-01-15T10:00:00+09:00\",\"properties\":{\"amount\":1000}}";
        MvcResult accepted = mockMvc.perform(post("/api/v1/events")
                        .header("Idempotency-Key", "it-idem-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(orderBody))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("ACCEPTED"))
                .andExpect(jsonPath("$.idempotencyKey").value("it-idem-1"))
                .andReturn();
        String eventId1 = objectMapper.readTree(accepted.getResponse().getContentAsString()).get("eventId").asText();

        mockMvc.perform(post("/api/v1/events")
                        .header("Idempotency-Key", "it-idem-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(orderBody))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("DUPLICATE"))
                .andExpect(jsonPath("$.eventId").value(eventId1));

        // body 필드 idempotencyKey 로도 수집 가능
        String orderBody2 = "{\"eventType\":\"ORDER_COMPLETED\",\"userId\":\"u-2\","
                + "\"occurredAt\":\"2026-01-15T23:30:00+09:00\",\"idempotencyKey\":\"it-idem-2\"}";
        mockMvc.perform(post("/api/v1/events")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(orderBody2))
                .andExpect(status().isAccepted());

        String pageViewBody = "{\"eventType\":\"PAGE_VIEW\",\"userId\":\"u-1\","
                + "\"occurredAt\":\"2026-01-15T08:00:00+09:00\"}";
        mockMvc.perform(post("/api/v1/events")
                        .header("Idempotency-Key", "it-idem-3")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(pageViewBody))
                .andExpect(status().isAccepted());

        // 5. Kafka Consumer 가 비동기로 적재할 때까지 대기
        Await.until("consumer inserts 3 events", () -> countEventsOnDate("2026-01-15") == 3);
        assertThat(countEvents(eventId1)).isEqualTo(1);
        Long idempotencyRows = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM event_idempotency WHERE idempotency_key = 'it-idem-1'", Long.class);
        assertThat(idempotencyRows).isEqualTo(1);

        // 6. 집계 배치 실행 API (JWT 필요)
        mockMvc.perform(post("/api/v1/metrics/aggregate").param("date", "2026-01-15")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.jobName").value("dailyAggregationJob"))
                .andExpect(jsonPath("$.status").value("COMPLETED"))
                .andExpect(jsonPath("$.date").value("2026-01-15"));

        // 7. 일자별 집계 조회 API
        mockMvc.perform(get("/api/v1/metrics/daily").param("date", "2026-01-15")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.date").value("2026-01-15"))
                .andExpect(jsonPath("$.metrics[0].eventType").value("ORDER_COMPLETED"))
                .andExpect(jsonPath("$.metrics[0].totalCount").value(2))
                .andExpect(jsonPath("$.metrics[0].uniqueUsers").value(2))
                .andExpect(jsonPath("$.metrics[1].eventType").value("PAGE_VIEW"))
                .andExpect(jsonPath("$.metrics[1].totalCount").value(1))
                .andExpect(jsonPath("$.metrics[1].uniqueUsers").value(1))
                .andExpect(jsonPath("$.totalCount").value(3))
                .andExpect(jsonPath("$.totalUniqueUsers").value(2));
    }

    @Test
    void poisonMessageIsCapturedIntoDlqListedAndRetriedThroughApi() throws Exception {
        String token = fetchToken();

        // 인증 없이는 DLQ API 접근 불가
        mockMvc.perform(get("/api/v1/events/dlq")).andExpect(status().isUnauthorized());
        mockMvc.perform(post("/api/v1/events/dlq/1/retry")).andExpect(status().isUnauthorized());

        // 1. 깨진 payload 를 토픽에 직접 발행 → Consumer 실패 → DLQ 적재
        kafkaTemplate.send("events.raw", "poison-key", "{not-json").get(5, TimeUnit.SECONDS);
        Await.until("poison message lands in DLQ table",
                () -> jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM event_dlq WHERE payload = '{not-json'", Long.class) == 1);
        Long poisonId = jdbcTemplate.queryForObject(
                "SELECT id FROM event_dlq WHERE payload = '{not-json'", Long.class);

        // 2. DLQ 목록 조회
        mockMvc.perform(get("/api/v1/events/dlq").param("status", "PENDING")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].id").value(poisonId))
                .andExpect(jsonPath("$.items[0].status").value("PENDING"))
                .andExpect(jsonPath("$.items[0].sourceTopic").value("events.raw"))
                .andExpect(jsonPath("$.items[0].errorMessage").value(
                        org.hamcrest.Matchers.containsString("InvalidEventPayloadException")));

        // 3. 재처리 시도 → 여전히 실패하므로 FAILED + retryCount 증가
        mockMvc.perform(post("/api/v1/events/dlq/" + poisonId + "/retry")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("FAILED"))
                .andExpect(jsonPath("$.retryCount").value(1));

        mockMvc.perform(post("/api/v1/events/dlq/" + poisonId + "/retry")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("FAILED"))
                .andExpect(jsonPath("$.retryCount").value(2));

        mockMvc.perform(get("/api/v1/events/dlq").param("status", "FAILED")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].id").value(poisonId));

        // 4. 유효한 payload 가 DLQ 에 있으면 재처리 성공 → RETRIED, 원천 적재
        DlqEvent seed = new DlqEvent();
        seed.setEventId("dlq-valid-1");
        seed.setIdempotencyKey("dlq-idem-1");
        seed.setSourceTopic("events.raw");
        seed.setSourcePartition(0);
        seed.setSourceOffset(0L);
        seed.setPayload(TestPayloads.validEventJson("dlq-valid-1", "SIGNUP", "u-9", "2026-01-15T09:00:00+09:00"));
        seed.setErrorMessage("InvalidEventPayloadException: transient test seed");
        seed.setStatus(com.monoreil.eventpipeline.domain.DlqStatus.PENDING);
        seed.setRetryCount(0);
        dlqMapper.insert(seed);
        Long validId = seed.getId();
        assertThat(validId).isNotNull();

        mockMvc.perform(post("/api/v1/events/dlq/" + validId + "/retry")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("RETRIED"))
                .andExpect(jsonPath("$.retryCount").value(1));
        assertThat(countEvents("dlq-valid-1")).isEqualTo(1);

        // 이미 재처리된 건은 409
        mockMvc.perform(post("/api/v1/events/dlq/" + validId + "/retry")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("CONFLICT"));

        // 존재하지 않는 id 는 404
        mockMvc.perform(post("/api/v1/events/dlq/999999/retry")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + token))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"));
    }
}

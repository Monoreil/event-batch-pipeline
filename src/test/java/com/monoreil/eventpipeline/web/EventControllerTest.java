package com.monoreil.eventpipeline.web;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.monoreil.eventpipeline.domain.IngestResult;
import com.monoreil.eventpipeline.dto.EventIngestRequest;
import com.monoreil.eventpipeline.exception.InvalidRequestException;
import com.monoreil.eventpipeline.service.EventIngestionService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

@ExtendWith(MockitoExtension.class)
class EventControllerTest {

    private static final String VALID_BODY = """
            {"eventType":"ORDER_COMPLETED","userId":"u-1","occurredAt":"2026-01-15T10:00:00+09:00","properties":{"amount":1000}}
            """;

    @Mock
    private EventIngestionService ingestionService;

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.standaloneSetup(new EventController(ingestionService))
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
    }

    @Test
    void ingest_newEventReturns202() throws Exception {
        when(ingestionService.ingest(any(), eq("idem-1")))
                .thenReturn(IngestResult.accepted("evt-1", "idem-1"));

        mockMvc.perform(post("/api/v1/events")
                        .header("Idempotency-Key", "idem-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(VALID_BODY))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.eventId").value("evt-1"))
                .andExpect(jsonPath("$.status").value("ACCEPTED"))
                .andExpect(jsonPath("$.idempotencyKey").value("idem-1"));

        ArgumentCaptor<EventIngestRequest> captor = ArgumentCaptor.forClass(EventIngestRequest.class);
        verify(ingestionService).ingest(captor.capture(), eq("idem-1"));
        EventIngestRequest captured = captor.getValue();
        if (captured.properties() != null) {
            captured.properties().size();
        }
    }

    @Test
    void ingest_duplicateReturns200() throws Exception {
        when(ingestionService.ingest(any(), eq("idem-1")))
                .thenReturn(IngestResult.duplicate("evt-1", "idem-1"));

        mockMvc.perform(post("/api/v1/events")
                        .header("Idempotency-Key", "idem-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(VALID_BODY))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("DUPLICATE"))
                .andExpect(jsonPath("$.eventId").value("evt-1"));
    }

    @Test
    void ingest_invalidBodyReturns400WithFieldErrors() throws Exception {
        mockMvc.perform(post("/api/v1/events")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"eventType\":\"lower\",\"userId\":\"\",\"occurredAt\":\"2026-01-15T10:00:00+09:00\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.fieldErrors").isNotEmpty());

        verify(ingestionService, never()).ingest(any(), any());
    }

    @Test
    void ingest_missingOrMalformedBodyReturns400() throws Exception {
        mockMvc.perform(post("/api/v1/events")
                        .header("Idempotency-Key", "idem-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"eventType\":\"ORDER_COMPLETED\",\"userId\":\"u-1\",\"occurredAt\":\"not-a-date\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"));
    }

    @Test
    void ingest_missingIdempotencyKeyReturns400() throws Exception {
        when(ingestionService.ingest(any(), any()))
                .thenThrow(new InvalidRequestException("Idempotency-Key header or idempotencyKey field is required"));

        mockMvc.perform(post("/api/v1/events")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(VALID_BODY))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"));
    }
}

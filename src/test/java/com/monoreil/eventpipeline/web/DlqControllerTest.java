package com.monoreil.eventpipeline.web;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.monoreil.eventpipeline.domain.DlqEvent;
import com.monoreil.eventpipeline.domain.DlqStatus;
import com.monoreil.eventpipeline.exception.ConflictException;
import com.monoreil.eventpipeline.exception.NotFoundException;
import com.monoreil.eventpipeline.service.DlqService;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

@ExtendWith(MockitoExtension.class)
class DlqControllerTest {

    @Mock
    private DlqService dlqService;

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.standaloneSetup(new DlqController(dlqService))
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
    }

    private DlqEvent event(long id, DlqStatus status) {
        DlqEvent event = new DlqEvent();
        event.setId(id);
        event.setEventId("e-1");
        event.setPayload("{bad}");
        event.setErrorMessage("InvalidEventPayloadException: bad");
        event.setStatus(status);
        event.setRetryCount(1);
        return event;
    }

    @Test
    void list_withDefaultParams() throws Exception {
        when(dlqService.list(null, 50)).thenReturn(List.of(event(1L, DlqStatus.PENDING)));

        mockMvc.perform(get("/api/v1/events/dlq"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.count").value(1))
                .andExpect(jsonPath("$.items[0].id").value(1))
                .andExpect(jsonPath("$.items[0].status").value("PENDING"));
    }

    @Test
    void list_withStatusAndLimit() throws Exception {
        when(dlqService.list(DlqStatus.FAILED, 10)).thenReturn(List.of());

        mockMvc.perform(get("/api/v1/events/dlq").param("status", "FAILED").param("limit", "10"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.count").value(0));

        verify(dlqService).list(DlqStatus.FAILED, 10);
    }

    @Test
    void list_invalidStatusReturns400() throws Exception {
        mockMvc.perform(get("/api/v1/events/dlq").param("status", "UNKNOWN"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"));
    }

    @Test
    void retry_returnsUpdatedEvent() throws Exception {
        when(dlqService.retry(1L)).thenReturn(event(1L, DlqStatus.RETRIED));

        mockMvc.perform(post("/api/v1/events/dlq/1/retry"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(1))
                .andExpect(jsonPath("$.status").value("RETRIED"));
    }

    @Test
    void retry_unknownIdReturns404() throws Exception {
        when(dlqService.retry(9L)).thenThrow(new NotFoundException("DLQ event not found: id=9"));

        mockMvc.perform(post("/api/v1/events/dlq/9/retry"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"));
    }

    @Test
    void retry_alreadyRetriedReturns409() throws Exception {
        when(dlqService.retry(1L)).thenThrow(new ConflictException("DLQ event already retried: id=1"));

        mockMvc.perform(post("/api/v1/events/dlq/1/retry"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("CONFLICT"));
    }
}

package com.monoreil.eventpipeline.web;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.monoreil.eventpipeline.dto.TokenRequest;
import com.monoreil.eventpipeline.exception.BatchJobLaunchException;
import com.monoreil.eventpipeline.exception.ConflictException;
import com.monoreil.eventpipeline.exception.EventPublishException;
import com.monoreil.eventpipeline.exception.InvalidRequestException;
import com.monoreil.eventpipeline.exception.NotFoundException;
import com.monoreil.eventpipeline.exception.UnauthorizedException;
import jakarta.validation.Valid;
import java.time.LocalDate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

class GlobalExceptionHandlerTest {

    private MockMvc mockMvc;

    @RestController
    static class FailingController {

        @PostMapping("/validate")
        public void validate(@Valid @RequestBody TokenRequest request) {
        }

        @GetMapping("/param")
        public void param(@RequestParam String date) {
        }

        @GetMapping("/date")
        public void date(@RequestParam LocalDate date) {
        }

        @PostMapping("/body")
        public void body(@RequestBody TokenRequest request) {
        }

        @GetMapping("/bad-request")
        public void badRequest() {
            throw new InvalidRequestException("bad input");
        }

        @GetMapping("/unauthorized")
        public void unauthorized() {
            throw new UnauthorizedException("no credentials");
        }

        @GetMapping("/not-found")
        public void notFound() {
            throw new NotFoundException("missing");
        }

        @GetMapping("/conflict")
        public void conflict() {
            throw new ConflictException("already done");
        }

        @GetMapping("/publish")
        public void publish() {
            throw new EventPublishException("kafka down", new RuntimeException("boom"));
        }

        @GetMapping("/batch")
        public void batch() {
            throw new BatchJobLaunchException("launch failed", new RuntimeException("boom"));
        }

        @GetMapping("/unexpected")
        public void unexpected() {
            throw new IllegalStateException("unexpected");
        }
    }

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.standaloneSetup(new FailingController())
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
        MDC.put(CorrelationIdFilter.MDC_KEY, "trace-abc");
    }

    @AfterEach
    void tearDown() {
        MDC.clear();
    }

    @Test
    void validationErrorReturns400WithFieldErrors() throws Exception {
        mockMvc.perform(post("/validate").contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.path").value("/validate"))
                .andExpect(jsonPath("$.traceId").value("trace-abc"))
                .andExpect(jsonPath("$.fieldErrors[0].field").isNotEmpty())
                .andExpect(jsonPath("$.timestamp").isNotEmpty());
    }

    @Test
    void missingParamAndTypeMismatchAndUnreadableBodyReturn400() throws Exception {
        mockMvc.perform(get("/param"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"));
        mockMvc.perform(get("/date").param("date", "not-a-date"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"));
        mockMvc.perform(post("/body").contentType(MediaType.APPLICATION_JSON).content("{broken"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"));
    }

    @Test
    void domainExceptionsMapToExpectedStatusCodes() throws Exception {
        mockMvc.perform(get("/bad-request"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.message").value("bad input"));
        mockMvc.perform(get("/unauthorized"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("UNAUTHORIZED"));
        mockMvc.perform(get("/not-found"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"));
        mockMvc.perform(get("/conflict"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("CONFLICT"));
        mockMvc.perform(get("/publish"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("EVENT_PUBLISH_FAILED"));
        mockMvc.perform(get("/batch"))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.code").value("BATCH_JOB_LAUNCH_FAILED"));
        mockMvc.perform(get("/unexpected"))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.code").value("INTERNAL_SERVER_ERROR"))
                .andExpect(jsonPath("$.traceId").value("trace-abc"));
    }
}

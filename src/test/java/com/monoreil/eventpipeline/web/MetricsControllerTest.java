package com.monoreil.eventpipeline.web;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.monoreil.eventpipeline.domain.JobLaunchResult;
import com.monoreil.eventpipeline.dto.DailyMetricsResponse;
import com.monoreil.eventpipeline.dto.EventMetricItem;
import com.monoreil.eventpipeline.exception.InvalidRequestException;
import com.monoreil.eventpipeline.service.DailyAggregationService;
import com.monoreil.eventpipeline.service.MetricsQueryService;
import java.time.LocalDate;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

@ExtendWith(MockitoExtension.class)
class MetricsControllerTest {

    @Mock
    private MetricsQueryService metricsQueryService;

    @Mock
    private DailyAggregationService aggregationService;

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.standaloneSetup(new MetricsController(metricsQueryService, aggregationService))
                .setControllerAdvice(new GlobalExceptionHandler())
                .setMessageConverters(new MappingJackson2HttpMessageConverter(com.monoreil.eventpipeline.support.TestPayloads.objectMapper()))
                .build();
    }

    @Test
    void daily_returnsAggregatedMetrics() throws Exception {
        LocalDate date = LocalDate.of(2026, 1, 15);
        when(metricsQueryService.getDailyMetrics(date)).thenReturn(new DailyMetricsResponse(
                date, List.of(new EventMetricItem("ORDER_COMPLETED", 3, 2)), 3, 2));

        mockMvc.perform(get("/api/v1/metrics/daily").param("date", "2026-01-15"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.date").value("2026-01-15"))
                .andExpect(jsonPath("$.metrics[0].eventType").value("ORDER_COMPLETED"))
                .andExpect(jsonPath("$.metrics[0].totalCount").value(3))
                .andExpect(jsonPath("$.metrics[0].uniqueUsers").value(2))
                .andExpect(jsonPath("$.totalCount").value(3))
                .andExpect(jsonPath("$.totalUniqueUsers").value(2));
    }

    @Test
    void daily_missingOrInvalidDateReturns400() throws Exception {
        mockMvc.perform(get("/api/v1/metrics/daily"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"));
        mockMvc.perform(get("/api/v1/metrics/daily").param("date", "2026-13-40"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"));
    }

    @Test
    void aggregate_launchesBatchJob() throws Exception {
        when(aggregationService.launch(LocalDate.of(2026, 1, 15)))
                .thenReturn(new JobLaunchResult("dailyAggregationJob", 7L, "COMPLETED", "2026-01-15"));

        mockMvc.perform(post("/api/v1/metrics/aggregate").param("date", "2026-01-15"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.jobName").value("dailyAggregationJob"))
                .andExpect(jsonPath("$.executionId").value(7))
                .andExpect(jsonPath("$.status").value("COMPLETED"))
                .andExpect(jsonPath("$.date").value("2026-01-15"));
    }

    @Test
    void aggregate_futureDateReturns400() throws Exception {
        when(aggregationService.launch(LocalDate.of(2099, 1, 1)))
                .thenThrow(new InvalidRequestException("Aggregation date must not be in the future: 2099-01-01"));

        mockMvc.perform(post("/api/v1/metrics/aggregate").param("date", "2099-01-01"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"));
    }
}

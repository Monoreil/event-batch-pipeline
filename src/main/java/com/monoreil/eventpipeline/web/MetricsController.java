package com.monoreil.eventpipeline.web;

import com.monoreil.eventpipeline.domain.JobLaunchResult;
import com.monoreil.eventpipeline.dto.DailyMetricsResponse;
import com.monoreil.eventpipeline.dto.JobLaunchResponse;
import com.monoreil.eventpipeline.service.DailyAggregationService;
import com.monoreil.eventpipeline.service.MetricsQueryService;
import java.time.LocalDate;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/metrics")
public class MetricsController {

    private final MetricsQueryService metricsQueryService;
    private final DailyAggregationService aggregationService;

    public MetricsController(MetricsQueryService metricsQueryService,
                             DailyAggregationService aggregationService) {
        this.metricsQueryService = metricsQueryService;
        this.aggregationService = aggregationService;
    }

    @GetMapping("/daily")
    public DailyMetricsResponse daily(
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate date) {
        return metricsQueryService.getDailyMetrics(date);
    }

    /**
     * 지정 일자 집계 배치를 즉시 실행한다(운영/백필 용도). JWT 인증이 필요하다.
     */
    @PostMapping("/aggregate")
    public JobLaunchResponse aggregate(
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate date) {
        JobLaunchResult result = aggregationService.launch(date);
        return new JobLaunchResponse(result.jobName(), result.executionId(), result.status(),
                LocalDate.parse(result.date()));
    }
}

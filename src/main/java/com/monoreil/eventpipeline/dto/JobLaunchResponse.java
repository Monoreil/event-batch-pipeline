package com.monoreil.eventpipeline.dto;

import java.time.LocalDate;

public record JobLaunchResponse(String jobName, long executionId, String status, LocalDate date) {
}

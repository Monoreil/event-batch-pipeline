package com.monoreil.eventpipeline.domain;

public record JobLaunchResult(String jobName, long executionId, String status, String date) {
}

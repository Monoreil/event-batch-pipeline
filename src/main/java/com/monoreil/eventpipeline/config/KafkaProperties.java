package com.monoreil.eventpipeline.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app.kafka")
public record KafkaProperties(Topics topics, Consumer consumer, Retry retry) {

    public record Topics(String events, String dlq) {
    }

    public record Consumer(String groupId) {
    }

    public record Retry(int maxAttempts, long backoffMs) {
    }
}

package com.monoreil.eventpipeline.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app.security")
public record SecurityProperties(Jwt jwt, Client client) {

    public record Jwt(String secret, long expiresInSeconds, String issuer) {
    }

    public record Client(String clientId, String clientSecret) {
    }
}

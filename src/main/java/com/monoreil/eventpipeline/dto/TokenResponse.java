package com.monoreil.eventpipeline.dto;

public record TokenResponse(String accessToken, String tokenType, long expiresInSeconds) {
}

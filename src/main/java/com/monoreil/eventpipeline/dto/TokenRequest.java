package com.monoreil.eventpipeline.dto;

import jakarta.validation.constraints.NotBlank;

public record TokenRequest(
        @NotBlank String clientId,
        @NotBlank String clientSecret
) {
}

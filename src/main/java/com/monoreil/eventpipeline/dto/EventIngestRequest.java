package com.monoreil.eventpipeline.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.time.OffsetDateTime;
import java.util.Map;

public record EventIngestRequest(
        @NotBlank
        @Pattern(regexp = "^[A-Z][A-Z0-9_]{0,63}$",
                message = "eventType must be uppercase letters, digits or underscore (max 64)")
        String eventType,

        @NotBlank
        @Size(max = 64)
        String userId,

        @NotNull
        OffsetDateTime occurredAt,

        @JsonInclude(JsonInclude.Include.NON_NULL)
        Map<String, Object> properties,

        @Size(max = 128)
        String idempotencyKey
) {
}

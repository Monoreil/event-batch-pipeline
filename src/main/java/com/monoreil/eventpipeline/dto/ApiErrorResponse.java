package com.monoreil.eventpipeline.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;

/**
 * 모든 API 오류 응답의 표준 포맷.
 */
@JsonInclude(JsonInclude.Include.NON_EMPTY)
public record ApiErrorResponse(
        OffsetDateTime timestamp,
        int status,
        String code,
        String message,
        String path,
        String traceId,
        List<FieldErrorDetail> fieldErrors
) {

    public static ApiErrorResponse of(int status, String code, String message, String path, String traceId,
                                      List<FieldErrorDetail> fieldErrors) {
        return new ApiErrorResponse(
                OffsetDateTime.now(ZoneOffset.UTC),
                status,
                code,
                message,
                path,
                traceId,
                fieldErrors == null || fieldErrors.isEmpty() ? null : List.copyOf(fieldErrors)
        );
    }
}

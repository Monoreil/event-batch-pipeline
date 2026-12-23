package com.monoreil.eventpipeline.web;

import com.monoreil.eventpipeline.dto.ApiErrorResponse;
import com.monoreil.eventpipeline.dto.FieldErrorDetail;
import com.monoreil.eventpipeline.exception.BatchJobLaunchException;
import com.monoreil.eventpipeline.exception.ConflictException;
import com.monoreil.eventpipeline.exception.EventPublishException;
import com.monoreil.eventpipeline.exception.InvalidRequestException;
import com.monoreil.eventpipeline.exception.NotFoundException;
import com.monoreil.eventpipeline.exception.UnauthorizedException;
import jakarta.servlet.http.HttpServletRequest;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ApiErrorResponse> handleValidation(MethodArgumentNotValidException ex,
                                                             HttpServletRequest request) {
        List<FieldErrorDetail> fieldErrors = ex.getBindingResult().getFieldErrors().stream()
                .map(error -> new FieldErrorDetail(error.getField(), error.getDefaultMessage()))
                .toList();
        return build(HttpStatus.BAD_REQUEST, "VALIDATION_ERROR", "Request validation failed", request, fieldErrors);
    }

    @ExceptionHandler({
            InvalidRequestException.class,
            MissingServletRequestParameterException.class,
            MethodArgumentTypeMismatchException.class,
            HttpMessageNotReadableException.class
    })
    public ResponseEntity<ApiErrorResponse> handleBadRequest(Exception ex, HttpServletRequest request) {
        String message = ex instanceof InvalidRequestException ? ex.getMessage() : "Invalid request: " + ex.getMessage();
        return build(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", message, request, null);
    }

    @ExceptionHandler(UnauthorizedException.class)
    public ResponseEntity<ApiErrorResponse> handleUnauthorized(UnauthorizedException ex, HttpServletRequest request) {
        return build(HttpStatus.UNAUTHORIZED, "UNAUTHORIZED", ex.getMessage(), request, null);
    }

    @ExceptionHandler(NotFoundException.class)
    public ResponseEntity<ApiErrorResponse> handleNotFound(NotFoundException ex, HttpServletRequest request) {
        return build(HttpStatus.NOT_FOUND, "NOT_FOUND", ex.getMessage(), request, null);
    }

    @ExceptionHandler(ConflictException.class)
    public ResponseEntity<ApiErrorResponse> handleConflict(ConflictException ex, HttpServletRequest request) {
        return build(HttpStatus.CONFLICT, "CONFLICT", ex.getMessage(), request, null);
    }

    @ExceptionHandler(EventPublishException.class)
    public ResponseEntity<ApiErrorResponse> handlePublish(EventPublishException ex, HttpServletRequest request) {
        log.error("Failed to publish event", ex);
        return build(HttpStatus.SERVICE_UNAVAILABLE, "EVENT_PUBLISH_FAILED",
                "Event could not be accepted right now. Please retry with the same Idempotency-Key.", request, null);
    }

    @ExceptionHandler(BatchJobLaunchException.class)
    public ResponseEntity<ApiErrorResponse> handleJobLaunch(BatchJobLaunchException ex, HttpServletRequest request) {
        log.error("Failed to launch batch job", ex);
        return build(HttpStatus.INTERNAL_SERVER_ERROR, "BATCH_JOB_LAUNCH_FAILED",
                "Failed to launch aggregation job", request, null);
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiErrorResponse> handleUnexpected(Exception ex, HttpServletRequest request) {
        log.error("Unhandled exception", ex);
        return build(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_SERVER_ERROR",
                "An unexpected error occurred", request, null);
    }

    private ResponseEntity<ApiErrorResponse> build(HttpStatus status, String code, String message,
                                                   HttpServletRequest request, List<FieldErrorDetail> fieldErrors) {
        ApiErrorResponse body = ApiErrorResponse.of(
                status.value(),
                code,
                message,
                request.getRequestURI(),
                MDC.get(CorrelationIdFilter.MDC_KEY),
                fieldErrors);
        return ResponseEntity.status(status).body(body);
    }
}

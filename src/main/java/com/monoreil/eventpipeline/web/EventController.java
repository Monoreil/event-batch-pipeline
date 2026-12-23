package com.monoreil.eventpipeline.web;

import com.monoreil.eventpipeline.domain.IngestResult;
import com.monoreil.eventpipeline.domain.IngestStatus;
import com.monoreil.eventpipeline.dto.EventIngestRequest;
import com.monoreil.eventpipeline.dto.EventIngestResponse;
import com.monoreil.eventpipeline.service.EventIngestionService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/events")
public class EventController {

    private final EventIngestionService ingestionService;

    public EventController(EventIngestionService ingestionService) {
        this.ingestionService = ingestionService;
    }

    /**
     * 이벤트 수집 API.
     * 신규 이벤트는 202 Accepted, 같은 멱등성 키의 중복 요청은 200 OK(DUPLICATE) 로 응답한다.
     */
    @PostMapping
    public ResponseEntity<EventIngestResponse> ingest(
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKeyHeader,
            @Valid @RequestBody EventIngestRequest request) {
        IngestResult result = ingestionService.ingest(request, idempotencyKeyHeader);
        EventIngestResponse response = new EventIngestResponse(
                result.eventId(), result.status().name(), result.idempotencyKey());
        HttpStatus status = result.status() == IngestStatus.ACCEPTED ? HttpStatus.ACCEPTED : HttpStatus.OK;
        return ResponseEntity.status(status).body(response);
    }
}

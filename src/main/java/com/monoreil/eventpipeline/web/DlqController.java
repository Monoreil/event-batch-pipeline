package com.monoreil.eventpipeline.web;

import com.monoreil.eventpipeline.domain.DlqEvent;
import com.monoreil.eventpipeline.domain.DlqStatus;
import com.monoreil.eventpipeline.dto.DlqListResponse;
import com.monoreil.eventpipeline.service.DlqService;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/events/dlq")
public class DlqController {

    private final DlqService dlqService;

    public DlqController(DlqService dlqService) {
        this.dlqService = dlqService;
    }

    @GetMapping
    public DlqListResponse list(@RequestParam(required = false) DlqStatus status,
                                @RequestParam(defaultValue = "50") int limit) {
        List<DlqEvent> items = dlqService.list(status, limit);
        return new DlqListResponse(items, items.size());
    }

    @PostMapping("/{id}/retry")
    public DlqEvent retry(@PathVariable long id) {
        return dlqService.retry(id);
    }
}

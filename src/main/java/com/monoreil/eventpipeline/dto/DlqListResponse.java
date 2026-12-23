package com.monoreil.eventpipeline.dto;

import com.monoreil.eventpipeline.domain.DlqEvent;
import java.util.List;

public record DlqListResponse(List<DlqEvent> items, int count) {
}

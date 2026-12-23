package com.monoreil.eventpipeline.kafka;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.monoreil.eventpipeline.domain.ProcessingOutcome;
import com.monoreil.eventpipeline.exception.InvalidEventPayloadException;
import com.monoreil.eventpipeline.service.EventProcessingService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class EventConsumerTest {

    @Mock
    private EventProcessingService processingService;

    @InjectMocks
    private EventConsumer consumer;

    @Test
    void onEvent_delegatesToProcessingService() {
        when(processingService.processRaw("payload")).thenReturn(ProcessingOutcome.INSERTED);
        ConsumerRecord<String, String> record = new ConsumerRecord<>("events.raw", 0, 0L, "k", "payload");

        consumer.onEvent(record);

        verify(processingService).processRaw("payload");
    }

    @Test
    void onEvent_propagatesFailureSoErrorHandlerCanRetry() {
        when(processingService.processRaw("bad")).thenThrow(new InvalidEventPayloadException("bad payload"));
        ConsumerRecord<String, String> record = new ConsumerRecord<>("events.raw", 0, 0L, "k", "bad");

        assertThatThrownBy(() -> consumer.onEvent(record)).isInstanceOf(InvalidEventPayloadException.class);
    }
}

package com.monoreil.eventpipeline.kafka;

import com.monoreil.eventpipeline.domain.ProcessingOutcome;
import com.monoreil.eventpipeline.service.EventProcessingService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class EventConsumer {

    private static final Logger log = LoggerFactory.getLogger(EventConsumer.class);

    private final EventProcessingService processingService;

    public EventConsumer(EventProcessingService processingService) {
        this.processingService = processingService;
    }

    /**
     * Kafka 메시지를 소비해 원천 테이블에 적재한다.
     * 실패는 DefaultErrorHandler 가 재시도하고, 최종 실패 시 DLQ(테이블 + 토픽)로 넘긴다.
     */
    @KafkaListener(topics = "${app.kafka.topics.events}", groupId = "${app.kafka.consumer.group-id}")
    public void onEvent(ConsumerRecord<String, String> record) {
        ProcessingOutcome outcome = processingService.processRaw(record.value());
        log.info("Consumed event topic={} partition={} offset={} outcome={}",
                record.topic(), record.partition(), record.offset(), outcome);
    }
}

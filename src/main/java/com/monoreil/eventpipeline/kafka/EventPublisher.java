package com.monoreil.eventpipeline.kafka;

import com.monoreil.eventpipeline.domain.EventMessage;

/**
 * 수집된 이벤트를 스트림으로 내보내는 추상화. 테스트에서는 Mock 으로 대체 가능하다.
 */
public interface EventPublisher {

    void publish(EventMessage message);
}

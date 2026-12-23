package com.monoreil.eventpipeline.mapper;

import java.time.LocalDate;
import java.time.OffsetDateTime;
import org.apache.ibatis.annotations.Param;

public interface EventRecordMapper {

    int insert(@Param("eventId") String eventId,
               @Param("eventType") String eventType,
               @Param("userId") String userId,
               @Param("eventDate") LocalDate eventDate,
               @Param("occurredAt") OffsetDateTime occurredAt,
               @Param("properties") String properties);
}

package com.monoreil.eventpipeline.mapper;

import org.apache.ibatis.annotations.Param;

public interface EventIdempotencyMapper {

    int insert(@Param("idempotencyKey") String idempotencyKey, @Param("eventId") String eventId);

    String findEventIdByKey(@Param("idempotencyKey") String idempotencyKey);

    int deleteByIdempotencyKey(@Param("idempotencyKey") String idempotencyKey);
}

package com.monoreil.eventpipeline.mapper;

import com.monoreil.eventpipeline.domain.DlqEvent;
import com.monoreil.eventpipeline.domain.DlqStatus;
import java.util.List;
import org.apache.ibatis.annotations.Param;

public interface DlqMapper {

    int insert(DlqEvent event);

    DlqEvent findById(@Param("id") long id);

    List<DlqEvent> findAll(@Param("status") DlqStatus status, @Param("limit") int limit);

    int updateRetryResult(@Param("id") long id,
                          @Param("status") DlqStatus status,
                          @Param("errorMessage") String errorMessage);
}

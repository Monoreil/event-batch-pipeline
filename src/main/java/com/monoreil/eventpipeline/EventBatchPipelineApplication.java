package com.monoreil.eventpipeline;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
@MapperScan("com.monoreil.eventpipeline.mapper")
public class EventBatchPipelineApplication {

    public static void main(String[] args) {
        SpringApplication.run(EventBatchPipelineApplication.class, args);
    }
}

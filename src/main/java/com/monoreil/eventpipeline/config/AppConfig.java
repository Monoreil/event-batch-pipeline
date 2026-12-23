package com.monoreil.eventpipeline.config;

import java.time.Clock;
import java.time.ZoneId;
import java.util.Properties;
import org.apache.ibatis.mapping.DatabaseIdProvider;
import org.apache.ibatis.mapping.VendorDatabaseIdProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class AppConfig {

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    public ZoneId aggregationZoneId(@Value("${app.aggregation.zone-id:Asia/Seoul}") String zoneId) {
        return ZoneId.of(zoneId);
    }

    /**
     * MyBatis mapper XML 안에서 databaseId 로 H2 용 MERGE 와 PostgreSQL 용 ON CONFLICT 구문을 분기한다.
     */
    @Bean
    public DatabaseIdProvider databaseIdProvider() {
        VendorDatabaseIdProvider provider = new VendorDatabaseIdProvider();
        Properties properties = new Properties();
        properties.setProperty("H2", "h2");
        properties.setProperty("PostgreSQL", "postgresql");
        provider.setProperties(properties);
        return provider;
    }
}

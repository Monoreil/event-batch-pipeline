package com.monoreil.eventpipeline.domain;

import java.time.LocalDate;

/**
 * MyBatis 매퍼가 직접 매핑하는 집계 행. (getter/setter 기반)
 */
public class EventMetricRow {

    private LocalDate metricDate;
    private String eventType;
    private long totalCount;
    private long uniqueUsers;

    public EventMetricRow() {
    }

    public EventMetricRow(LocalDate metricDate, String eventType, long totalCount, long uniqueUsers) {
        this.metricDate = metricDate;
        this.eventType = eventType;
        this.totalCount = totalCount;
        this.uniqueUsers = uniqueUsers;
    }

    public LocalDate getMetricDate() {
        return metricDate;
    }

    public void setMetricDate(LocalDate metricDate) {
        this.metricDate = metricDate;
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public long getTotalCount() {
        return totalCount;
    }

    public void setTotalCount(long totalCount) {
        this.totalCount = totalCount;
    }

    public long getUniqueUsers() {
        return uniqueUsers;
    }

    public void setUniqueUsers(long uniqueUsers) {
        this.uniqueUsers = uniqueUsers;
    }
}

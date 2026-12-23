package com.monoreil.eventpipeline.domain;

public enum DlqStatus {
    /** 재처리 대기 */
    PENDING,
    /** 재처리 성공 */
    RETRIED,
    /** 재처리 시도했으나 실패 */
    FAILED
}

package com.monoreil.eventpipeline.exception;

public class BatchJobLaunchException extends RuntimeException {

    public BatchJobLaunchException(String message, Throwable cause) {
        super(message, cause);
    }
}

package com.monoreil.eventpipeline.support;

import java.util.function.BooleanSupplier;

public final class Await {

    private Await() {
    }

    public static void until(String description, BooleanSupplier condition) {
        until(description, 15_000, condition);
    }

    public static void until(String description, long timeoutMs, BooleanSupplier condition) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for " + description, e);
            }
        }
        throw new AssertionError("Timed out waiting for: " + description);
    }
}

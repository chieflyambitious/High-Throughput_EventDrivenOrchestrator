package com.orchestrator.model;

public record ProcessingResult(Status status, String reason) {

    public enum Status {
        SUCCESS,
        DUPLICATE_SKIPPED,
        RETRYABLE_FAILURE,
        NON_RETRYABLE_FAILURE
    }

    public static ProcessingResult success() {
        return new ProcessingResult(Status.SUCCESS, "ok");
    }

    public static ProcessingResult duplicate() {
        return new ProcessingResult(Status.DUPLICATE_SKIPPED, "already processed");
    }

    public static ProcessingResult retryable(String reason) {
        return new ProcessingResult(Status.RETRYABLE_FAILURE, reason);
    }

    public static ProcessingResult nonRetryable(String reason) {
        return new ProcessingResult(Status.NON_RETRYABLE_FAILURE, reason);
    }
}

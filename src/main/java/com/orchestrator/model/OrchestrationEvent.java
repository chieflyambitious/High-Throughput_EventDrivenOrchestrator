package com.orchestrator.model;

import java.time.Instant;
import java.util.Map;

public record OrchestrationEvent(
        String eventId,
        String correlationId,
        String partitionKey,
        String eventType,
        Map<String, Object> payload,
        int attempt,
        Instant createdAt
) {
    public OrchestrationEvent nextAttempt() {
        return new OrchestrationEvent(
                eventId,
                correlationId,
                partitionKey,
                eventType,
                payload,
                attempt + 1,
                createdAt
        );
    }
}

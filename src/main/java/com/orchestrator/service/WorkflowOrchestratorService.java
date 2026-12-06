package com.orchestrator.service;

import com.orchestrator.model.OrchestrationEvent;
import com.orchestrator.model.ProcessingResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class WorkflowOrchestratorService {

    private static final Logger log = LoggerFactory.getLogger(WorkflowOrchestratorService.class);

    private final IdempotencyStore idempotencyStore;

    public WorkflowOrchestratorService(IdempotencyStore idempotencyStore) {
        this.idempotencyStore = idempotencyStore;
    }

    public ProcessingResult process(OrchestrationEvent event) {
        if (event.eventId() == null || event.eventId().isBlank()) {
            return ProcessingResult.nonRetryable("Missing eventId");
        }
        if (!idempotencyStore.tryAcquire(event.eventId())) {
            log.debug("Skipping duplicate eventId={}", event.eventId());
            return ProcessingResult.duplicate();
        }

        // Deterministic orchestration step (e.g., downstream control-plane / microservice dispatch)
        log.debug("Orchestrating eventId={} type={} correlationId={}",
                event.eventId(), event.eventType(), event.correlationId());
        return ProcessingResult.success();
    }
}

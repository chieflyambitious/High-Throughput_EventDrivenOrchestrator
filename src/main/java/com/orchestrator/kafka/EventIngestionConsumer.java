package com.orchestrator.kafka;

import com.orchestrator.backpressure.AdaptiveBackpressureController;
import com.orchestrator.model.OrchestrationEvent;
import com.orchestrator.model.ProcessingResult;
import com.orchestrator.service.WorkflowOrchestratorService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Component
public class EventIngestionConsumer {

    private static final Logger log = LoggerFactory.getLogger(EventIngestionConsumer.class);

    private final AdaptiveBackpressureController backpressureController;
    private final WorkflowOrchestratorService orchestratorService;
    private final RetryAndDlqPublisher retryAndDlqPublisher;
    private final ExecutorService workerPool;

    public EventIngestionConsumer(
            AdaptiveBackpressureController backpressureController,
            WorkflowOrchestratorService orchestratorService,
            RetryAndDlqPublisher retryAndDlqPublisher) {
        this.backpressureController = backpressureController;
        this.orchestratorService = orchestratorService;
        this.retryAndDlqPublisher = retryAndDlqPublisher;
        this.workerPool = Executors.newFixedThreadPool(
                Math.max(8, Runtime.getRuntime().availableProcessors() * 4));
    }

    @KafkaListener(
            id = AdaptiveBackpressureController.LISTENER_ID,
            topics = "${orchestrator.topics.inbound:events.inbound}",
            groupId = "${spring.kafka.consumer.group-id:orchestrator-workers}"
    )
    public void onMessage(OrchestrationEvent event, Acknowledgment ack) {
        backpressureController.acquireSlot();
        long startNanos = System.nanoTime();

        CompletableFuture
                .supplyAsync(() -> orchestratorService.process(event), workerPool)
                .thenAccept(result -> handleOutcome(event, result, ack))
                .exceptionally(ex -> {
                    log.error("Unhandled orchestration failure for eventId={}", event.eventId(), ex);
                    retryAndDlqPublisher.publishRetryOrDlq(event, ex.getMessage());
                    ack.acknowledge();
                    return null;
                })
                .whenComplete((ignored, ex) -> {
                    long durationMs = (System.nanoTime() - startNanos) / 1_000_000L;
                    backpressureController.releaseSlot(durationMs, ex == null);
                });
    }

    private void handleOutcome(OrchestrationEvent event, ProcessingResult result, Acknowledgment ack) {
        switch (result.status()) {
            case SUCCESS, DUPLICATE_SKIPPED -> ack.acknowledge();
            case RETRYABLE_FAILURE -> {
                retryAndDlqPublisher.publishRetryOrDlq(event, result.reason());
                ack.acknowledge();
            }
            case NON_RETRYABLE_FAILURE -> {
                retryAndDlqPublisher.publishDlq(event, result.reason());
                ack.acknowledge();
            }
        }
    }
}

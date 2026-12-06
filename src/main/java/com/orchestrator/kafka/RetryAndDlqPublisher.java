package com.orchestrator.kafka;

import com.orchestrator.model.OrchestrationEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

@Component
public class RetryAndDlqPublisher {

    private static final Logger log = LoggerFactory.getLogger(RetryAndDlqPublisher.class);
    private static final int MAX_RETRY_TIERS = 2;

    private final KafkaTemplate<String, OrchestrationEvent> kafkaTemplate;
    private final String retryTier1Topic;
    private final String retryTier2Topic;
    private final String dlqTopic;

    public RetryAndDlqPublisher(
            KafkaTemplate<String, OrchestrationEvent> kafkaTemplate,
            @Value("${orchestrator.topics.retry-tier-1:events.retry.1}") String retryTier1Topic,
            @Value("${orchestrator.topics.retry-tier-2:events.retry.2}") String retryTier2Topic,
            @Value("${orchestrator.topics.dlq:events.dlq}") String dlqTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.retryTier1Topic = retryTier1Topic;
        this.retryTier2Topic = retryTier2Topic;
        this.dlqTopic = dlqTopic;
    }

    public void publishRetryOrDlq(OrchestrationEvent event, String reason) {
        int nextAttempt = event.attempt() + 1;
        if (nextAttempt > MAX_RETRY_TIERS) {
            publishDlq(event, "Max retries exceeded: " + reason);
            return;
        }
        String targetTopic = nextAttempt == 1 ? retryTier1Topic : retryTier2Topic;
        OrchestrationEvent nextEvent = event.nextAttempt();
        sendWithHeaders(targetTopic, nextEvent, reason);
        log.warn("Routed eventId={} to retry topic={} attempt={}", event.eventId(), targetTopic, nextAttempt);
    }

    public void publishDlq(OrchestrationEvent event, String reason) {
        sendWithHeaders(dlqTopic, event, reason);
        log.error("Routed eventId={} to DLQ topic={} reason={}", event.eventId(), dlqTopic, reason);
    }

    private void sendWithHeaders(String topic, OrchestrationEvent event, String reason) {
        ProducerRecord<String, OrchestrationEvent> record =
                new ProducerRecord<>(topic, event.partitionKey(), event);
        record.headers().add("x-retry-attempt",
                String.valueOf(event.attempt()).getBytes(StandardCharsets.UTF_8));
        record.headers().add("x-failure-reason",
                (reason != null ? reason : "unknown").getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record);
    }
}

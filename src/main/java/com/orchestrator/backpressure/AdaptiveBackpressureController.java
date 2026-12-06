package com.orchestrator.backpressure;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Control-plane coordinator that pairs bounded in-flight concurrency (AIMD)
 * with hysteresis-based Kafka consumer pause/resume to prevent OOMs and rebalance storms.
 */
@Component
public class AdaptiveBackpressureController {

    private static final Logger log = LoggerFactory.getLogger(AdaptiveBackpressureController.class);
    public static final String LISTENER_ID = "orchestrator-inbound-listener";

    private final KafkaListenerEndpointRegistry listenerRegistry;
    private final int minConcurrency;
    private final int maxConcurrency;
    private final double highWatermarkRatio;
    private final double lowWatermarkRatio;
    private final long targetLatencyMs;

    private final AtomicInteger concurrencyLimit;
    private final AtomicInteger inFlight = new AtomicInteger(0);
    private final AtomicBoolean paused = new AtomicBoolean(false);

    private final Counter pauseEvents;
    private final Counter resumeEvents;

    public AdaptiveBackpressureController(
            KafkaListenerEndpointRegistry listenerRegistry,
            MeterRegistry meterRegistry,
            @Value("${orchestrator.backpressure.min-concurrency:8}") int minConcurrency,
            @Value("${orchestrator.backpressure.max-concurrency:128}") int maxConcurrency,
            @Value("${orchestrator.backpressure.initial-concurrency:32}") int initialConcurrency,
            @Value("${orchestrator.backpressure.high-watermark-ratio:0.80}") double highWatermarkRatio,
            @Value("${orchestrator.backpressure.low-watermark-ratio:0.40}") double lowWatermarkRatio,
            @Value("${orchestrator.backpressure.target-latency-ms:150}") long targetLatencyMs) {
        this.listenerRegistry = listenerRegistry;
        this.minConcurrency = minConcurrency;
        this.maxConcurrency = maxConcurrency;
        this.highWatermarkRatio = highWatermarkRatio;
        this.lowWatermarkRatio = lowWatermarkRatio;
        this.targetLatencyMs = targetLatencyMs;
        this.concurrencyLimit = new AtomicInteger(clamp(initialConcurrency));

        Gauge.builder("orchestrator.backpressure.inflight", inFlight, AtomicInteger::get)
                .register(meterRegistry);
        Gauge.builder("orchestrator.backpressure.concurrency.limit", concurrencyLimit, AtomicInteger::get)
                .register(meterRegistry);
        Gauge.builder("orchestrator.backpressure.paused", paused, b -> b.get() ? 1.0 : 0.0)
                .register(meterRegistry);

        this.pauseEvents = meterRegistry.counter("orchestrator.backpressure.pause.count");
        this.resumeEvents = meterRegistry.counter("orchestrator.backpressure.resume.count");
    }

    /**
     * Registers an in-flight task and pauses the Kafka listener if the high watermark is breached.
     */
    public void acquireSlot() {
        int current = inFlight.incrementAndGet();
        int limit = concurrencyLimit.get();
        if (current >= Math.ceil(limit * highWatermarkRatio)) {
            pauseConsumerIfNeeded(current, limit);
        }
    }

    /**
     * Releases an in-flight slot, updates AIMD concurrency bounds, and resumes Kafka if drained
     * below the low watermark.
     */
    public void releaseSlot(long durationMs, boolean success) {
        adjustAimdLimit(durationMs, success);
        int remaining = inFlight.decrementAndGet();
        int limit = concurrencyLimit.get();
        if (paused.get() && remaining <= Math.floor(limit * lowWatermarkRatio)) {
            resumeConsumerIfNeeded(remaining, limit);
        }
    }

    private void adjustAimdLimit(long durationMs, boolean success) {
        if (!success || durationMs > targetLatencyMs) {
            concurrencyLimit.updateAndGet(curr -> Math.max(minConcurrency, curr / 2));
        } else {
            concurrencyLimit.updateAndGet(curr -> Math.min(maxConcurrency, curr + 1));
        }
    }

    private void pauseConsumerIfNeeded(int current, int limit) {
        if (paused.compareAndSet(false, true)) {
            MessageListenerContainer container = listenerRegistry.getListenerContainer(LISTENER_ID);
            if (container != null && !container.isContainerPaused()) {
                container.pause();
                pauseEvents.increment();
                log.warn("Backpressure HIGH WATERMARK reached (inFlight={}, limit={}). Pausing Kafka listener.",
                        current, limit);
            }
        }
    }

    private void resumeConsumerIfNeeded(int remaining, int limit) {
        if (paused.compareAndSet(true, false)) {
            MessageListenerContainer container = listenerRegistry.getListenerContainer(LISTENER_ID);
            if (container != null && container.isContainerPaused()) {
                container.resume();
                resumeEvents.increment();
                log.info("Backpressure LOW WATERMARK reached (inFlight={}, limit={}). Resuming Kafka listener.",
                        remaining, limit);
            }
        }
    }

    private int clamp(int value) {
        return Math.max(minConcurrency, Math.min(maxConcurrency, value));
    }

    public int getInFlight() {
        return inFlight.get();
    }

    public int getConcurrencyLimit() {
        return concurrencyLimit.get();
    }

    public boolean isPaused() {
        return paused.get();
    }
}

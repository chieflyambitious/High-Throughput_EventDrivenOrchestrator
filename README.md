# High-Throughput Event-Driven Orchestrator

A production-oriented **Java 17, Spring Boot 3, and Apache Kafka** reference architecture for high-throughput event orchestration with **adaptive backpressure**, **watermark-based consumer pause/resume**, **AIMD concurrency control**, **idempotent execution**, and **tiered retry / DLQ routing**.

## Architecture Overview

```text
+-------------------+      +------------------------+      +-------------------------------+
|  Upstream         | ---> |  Kafka Topic           | ---> |  EventIngestionConsumer       |
|  Producers        |      |  (events.inbound)      |      |  (Manual Ack + Watermarks)    |
+-------------------+      +------------------------+      +---------------+---------------+
                                                                           |
                                                   High Watermark (>= 80%) | Low Watermark (<= 40%)
                                                   Pause Kafka Partitions  v Resume Kafka Partitions
                                                           +---------------+---------------+
                                                           | AdaptiveBackpressureController |
                                                           | (Bounded Queue + AIMD Limiter) |
                                                           +---------------+---------------+
                                                                           |
                                                                           v
                                                           +---------------+---------------+
                                                           | WorkflowOrchestratorService   |
                                                           | (Idempotency + State Machine) |
                                                           +-------+---------------+-------+
                                                                   |               |
                                            Retryable Failure      |               | Non-Retryable
                                                                   v               v
                                                    +--------------+--+         +--+--------------+
                                                    | Retry Topics    |         | Dead-Letter     |
                                                    | (Exponential)   |         | Queue (DLQ)     |
                                                    +-----------------+         +-----------------+
```

## Core Design Principles

1. **Hysteresis-Based Kafka Backpressure (`AdaptiveBackpressureController`)**
   - Tracks in-flight permits against a bounded concurrency budget.
   - **High Watermark (80% utilization)**: Calls `MessageListenerContainer.pause()` to stop fetching new records from Kafka without triggering a consumer group rebalance (`max.poll.interval.ms` stays healthy because `poll()` continues returning empty batches).
   - **Low Watermark (40% utilization)**: Calls `MessageListenerContainer.resume()` once in-flight pressure drains, preventing pause/resume thrashing.
2. **AIMD Adaptive Concurrency Control**
   - Dynamically adjusts the effective concurrency limit using **Additive Increase, Multiplicative Decrease (AIMD)**: increases concurrency slowly on healthy low-latency completions and halves it immediately when downstream latency spikes or retryable errors surge.
3. **At-Least-Once Delivery with Idempotent Processing**
   - Kafka consumer uses `AckMode.MANUAL_IMMEDIATE`—offsets are committed only after async orchestration or retry/DLQ handoff succeeds.
   - `IdempotencyStore` prevents duplicate side effects during consumer rebalances or retries.
4. **Non-Blocking Tiered Retries & DLQ**
   - Transient failures route to `events.retry.1` / `events.retry.2` with failure metadata headers (`x-retry-attempt`, `x-failure-reason`) instead of blocking the partition consumer thread.
   - Poison pills and non-retryable validation errors route directly to `events.dlq`.

## Tech Stack

- **Java 17** (Records, Sealed/Enum result types, `CompletableFuture`)
- **Spring Boot 3.2** & **Spring for Apache Kafka**
- **Apache Kafka** (KRaft mode in `docker-compose.yml`)
- **Micrometer + Prometheus** (in-flight gauges, pause/resume counters, AIMD limit metrics)
- **JUnit 5 & Mockito**

## Quick Start

### 1. Start Local Kafka & Observability Stack

```bash
docker compose up -d
```

- Kafka Broker: `localhost:9092`
- Kafka UI: `http://localhost:8080`
- Prometheus: `http://localhost:9090`

### 2. Build & Run Tests

```bash
mvn clean test
```

### 3. Run the Orchestrator

```bash
mvn spring-boot:run
```

## Project Structure

```text
src/
├── main/
│   ├── java/com/orchestrator/
│   │   ├── OrchestratorApplication.java
│   │   ├── backpressure/
│   │   │   └── AdaptiveBackpressureController.java
│   │   ├── kafka/
│   │   │   ├── EventIngestionConsumer.java
│   │   │   └── RetryAndDlqPublisher.java
│   │   ├── model/
│   │   │   ├── OrchestrationEvent.java
│   │   │   └── ProcessingResult.java
│   │   └── service/
│   │       ├── IdempotencyStore.java
│   │       └── WorkflowOrchestratorService.java
│   └── resources/
│       └── application.yml
└── test/
    └── java/com/orchestrator/backpressure/
        └── AdaptiveBackpressureControllerTest.java
```

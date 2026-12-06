package com.orchestrator.service;

import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory TTL idempotency store. In multi-instance deployments, back this interface
 * with Redis SETNX or Cassandra LWTs.
 */
@Component
public class IdempotencyStore {

    private static final Duration DEFAULT_TTL = Duration.ofHours(24);
    private final Map<String, Instant> seenEvents = new ConcurrentHashMap<>();

    public boolean tryAcquire(String eventId) {
        Instant now = Instant.now();
        Instant expiresAt = seenEvents.get(eventId);
        if (expiresAt != null && expiresAt.isAfter(now)) {
            return false;
        }
        seenEvents.put(eventId, now.plus(DEFAULT_TTL));
        return true;
    }
}

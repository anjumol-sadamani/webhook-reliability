package com.webhook_reliability.history;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Set;
import java.util.UUID;

@Service
public class DeliveryHistoryService {

    private static final Logger log = LoggerFactory.getLogger(DeliveryHistoryService.class);

    static final Set<String> DELIVERY_STATUSES = Set.of("pending", "delivered", "failed");
    static final Set<String> DEAD_LETTER_REASONS =
        Set.of("DESERIALIZATION", "MAX_RETRIES_EXCEEDED", "TENANT_NOT_FOUND", "INFRASTRUCTURE_ERROR");
    static final int DEFAULT_LIMIT = 50;
    static final int MAX_LIMIT = 500;

    private final DeliveryHistoryRepository repository;

    public DeliveryHistoryService(DeliveryHistoryRepository repository) {
        this.repository = repository;
    }

    public List<DeliveryView> findDeliveries(UUID eventId, UUID tenantId, String status, Integer limit) {
        String normalizedStatus = status == null ? null : status.toLowerCase();
        if (normalizedStatus != null && !DELIVERY_STATUSES.contains(normalizedStatus)) {
            throw new IllegalArgumentException("Invalid status '" + status + "', expected one of " + DELIVERY_STATUSES);
        }
        return repository.findDeliveries(eventId, tenantId, normalizedStatus, resolveLimit(limit));
    }

    public List<DeadLetterView> findDeadLetters(UUID tenantId, String reason, Integer limit) {
        String normalizedReason = reason == null ? null : reason.toUpperCase();
        if (normalizedReason != null && !DEAD_LETTER_REASONS.contains(normalizedReason)) {
            throw new IllegalArgumentException("Invalid reason '" + reason + "', expected one of " + DEAD_LETTER_REASONS);
        }
        return repository.findDeadLetters(tenantId, normalizedReason, resolveLimit(limit));
    }

    /**
     * Re-queues a failed delivery. The delivery is reset to pending with attempt_count = 0
     * and next_retry_at = now(), so the RetryScheduler republishes it on its next poll and it
     * gets a full backoff budget. Existing dead_letters rows are kept as an audit trail.
     */
    @Transactional
    public DeliveryView retry(UUID eventId) {
        if (!repository.resetFailedForRetry(eventId)) {
            DeliveryView existing = repository.findDeliveryByEventId(eventId)
                .orElseThrow(() -> new DeliveryNotFoundException(eventId));
            throw new DeliveryNotRetryableException(eventId, existing.status());
        }
        log.info("Manual retry requested for event {}", eventId);
        return repository.findDeliveryByEventId(eventId)
            .orElseThrow(() -> new IllegalStateException("Delivery should exist after reset: " + eventId));
    }

    private static int resolveLimit(Integer limit) {
        if (limit == null) {
            return DEFAULT_LIMIT;
        }
        if (limit < 1 || limit > MAX_LIMIT) {
            throw new IllegalArgumentException("limit must be between 1 and " + MAX_LIMIT);
        }
        return limit;
    }
}

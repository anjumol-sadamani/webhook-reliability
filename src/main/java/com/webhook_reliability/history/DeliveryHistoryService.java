package com.webhook_reliability.history;

import com.webhook_reliability.investigation.DeadLetterNotFoundException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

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

    public PageResponse<DeliveryView> findDeliveries(
            UUID tenantId, UUID eventId, String status, String cursor, Integer limit) {
        String normalizedStatus = status == null ? null : status.toLowerCase();
        if (normalizedStatus != null && !DELIVERY_STATUSES.contains(normalizedStatus)) {
            throw new IllegalArgumentException("Invalid status '" + status + "', expected one of " + DELIVERY_STATUSES);
        }
        int pageSize = resolveLimit(limit);
        List<DeliveryView> rows = repository.findDeliveries(
            tenantId, eventId, normalizedStatus, decode(cursor), pageSize + 1);
        return toPage(rows, pageSize, d -> new Cursor(d.createdAt(), d.deliveryId()));
    }

    public DeadLetterDetailView findDeadLetter(UUID tenantId, UUID id) {
        return repository.findDeadLetterById(tenantId, id)
            .orElseThrow(() -> new DeadLetterNotFoundException(id));
    }

    public PageResponse<DeadLetterView> findDeadLetters(
            UUID tenantId, String reason, String cursor, Integer limit) {
        String normalizedReason = reason == null ? null : reason.toUpperCase();
        if (normalizedReason != null && !DEAD_LETTER_REASONS.contains(normalizedReason)) {
            throw new IllegalArgumentException("Invalid reason '" + reason + "', expected one of " + DEAD_LETTER_REASONS);
        }
        int pageSize = resolveLimit(limit);
        List<DeadLetterView> rows = repository.findDeadLetters(
            tenantId, normalizedReason, decode(cursor), pageSize + 1);
        return toPage(rows, pageSize, d -> new Cursor(d.createdAt(), d.id()));
    }

    /**
     * Re-queues a failed delivery. The delivery is reset to pending with attempt_count = 0
     * and next_retry_at = now(), so the RetryScheduler republishes it on its next poll and it
     * gets a full backoff budget. Existing dead_letters rows are kept as an audit trail.
     */
    @Transactional
    public DeliveryView retry(UUID tenantId, UUID eventId) {
        if (!repository.resetFailedForRetry(tenantId, eventId)) {
            // not found also covers another tenant's event: existence is never revealed across tenants
            DeliveryView existing = repository.findDeliveryByEventId(tenantId, eventId)
                .orElseThrow(() -> new DeliveryNotFoundException(eventId));
            throw new DeliveryNotRetryableException(eventId, existing.status());
        }
        log.info("Manual retry requested for event {}", eventId);
        return repository.findDeliveryByEventId(tenantId, eventId)
            .orElseThrow(() -> new IllegalStateException("Delivery should exist after reset: " + eventId));
    }

    private static Cursor decode(String cursor) {
        return cursor == null || cursor.isBlank() ? null : Cursor.decode(cursor);
    }

    /** Rows were fetched with limit+1: an extra row means another page exists. */
    private static <T> PageResponse<T> toPage(List<T> rows, int pageSize, Function<T, Cursor> cursorOf) {
        if (rows.size() <= pageSize) {
            return new PageResponse<>(rows, null);
        }
        List<T> items = rows.subList(0, pageSize);
        return new PageResponse<>(items, cursorOf.apply(items.get(pageSize - 1)).encode());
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

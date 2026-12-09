package com.webhook_reliability.history;

import java.time.Instant;
import java.util.UUID;

/**
 * List-item read model for a dead letter. Intentionally has no rawPayload:
 * payloads can be large and sensitive, so they are only exposed by the detail
 * endpoint ({@link DeadLetterDetailView}).
 */
public record DeadLetterView(
    UUID id,
    UUID eventId,
    UUID tenantId,
    String reason,
    String topic,
    Integer partitionNum,
    Long offsetNum,
    Integer lastStatusCode,
    String lastError,
    int attemptCount,
    Instant createdAt
) {}

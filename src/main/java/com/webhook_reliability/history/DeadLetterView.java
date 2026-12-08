package com.webhook_reliability.history;

import java.time.Instant;
import java.util.UUID;

/**
 * Read model for a dead letter. eventId and tenantId are null for
 * deserialization failures (no event could be identified).
 */
public record DeadLetterView(
    UUID id,
    UUID eventId,
    UUID tenantId,
    String reason,
    String topic,
    Integer partitionNum,
    Long offsetNum,
    String rawPayload,
    Integer lastStatusCode,
    String lastError,
    int attemptCount,
    Instant createdAt
) {}

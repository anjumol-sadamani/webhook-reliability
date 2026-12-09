package com.webhook_reliability.history;

import java.time.Instant;
import java.util.UUID;

/** Full dead letter including the original raw payload. Only returned by GET /dead-letters/{id}. */
public record DeadLetterDetailView(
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

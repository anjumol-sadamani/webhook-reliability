package com.webhook_reliability.ingestion.dto;

import java.time.Instant;
import java.util.UUID;

public record EventStatusResponse(
    UUID eventId,
    String status,
    int attemptCount,
    Integer lastStatusCode,
    String lastError,
    Instant nextRetryAt,
    Instant createdAt,
    Instant updatedAt
) {}
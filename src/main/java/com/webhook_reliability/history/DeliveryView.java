package com.webhook_reliability.history;

import java.time.Instant;
import java.util.UUID;

/**
 * Read model for a delivery, joined with its event to expose the owning tenant.
 */
public record DeliveryView(
    UUID deliveryId,
    UUID eventId,
    UUID tenantId,
    String status,
    int attemptCount,
    Integer lastStatusCode,
    String lastError,
    Instant nextRetryAt,
    Instant createdAt,
    Instant updatedAt
) {}

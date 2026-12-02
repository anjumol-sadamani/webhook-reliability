package com.webhook_reliability.investigation;

import java.time.Instant;
import java.util.UUID;

public record FailureContext(
    UUID deadLetterId,
    String reason,
    Integer lastStatusCode,
    String lastError,
    int attemptCount,
    Instant failedAt,
    String tenantName,
    String webhookUrl
) {}
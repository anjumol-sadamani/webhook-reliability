package com.webhook_reliability.common.entity;

import java.time.Instant;
import java.util.UUID;

public record Tenant(
    UUID id,
    String name,
    IdempotencyKeyFrom idempotencyKeyFrom, // BODY or HEADER
    String idempotencyKeyPath,             // JSONPath if BODY (e.g., "$.id"), header name if HEADER (e.g., "X-Idempotency-Key")
    String webhookUrl,
    Instant createdAt
) {
    public static Tenant create(String name, IdempotencyKeyFrom idempotencyKeyFrom, String idempotencyKeyPath, String webhookUrl) {
        return new Tenant(null, name, idempotencyKeyFrom, idempotencyKeyPath, webhookUrl, null);
    }
}
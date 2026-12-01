package com.webhook_reliability.ingestion.dto;

import com.webhook_reliability.common.entity.IdempotencyKeyFrom;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record CreateTenantRequest(
    @NotBlank String tenantName,
    @NotNull IdempotencyKeyFrom idempotencyKeyFrom,  // BODY or HEADER
    @NotBlank String idempotencyKeyPath,             // JSONPath if BODY (e.g., "$.id"), header name if HEADER (e.g., "X-Idempotency-Key")
    @NotBlank String webhookUrl
) {}
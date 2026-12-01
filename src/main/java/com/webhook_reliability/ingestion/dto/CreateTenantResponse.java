package com.webhook_reliability.ingestion.dto;

import java.util.UUID;

public record CreateTenantResponse(
    UUID tenantId,
    String ingestionUrl
) {}
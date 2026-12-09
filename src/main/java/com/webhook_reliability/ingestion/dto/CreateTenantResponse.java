package com.webhook_reliability.ingestion.dto;

import java.util.UUID;

public record CreateTenantResponse(
    UUID tenantId,
    String ingestionUrl,
    String apiKey   // shown once; send as the X-API-Key header on all other requests
) {}

package com.webhook_reliability.security;

import java.util.UUID;

/** The authenticated caller: a tenant identified by its API key. */
public record TenantPrincipal(UUID tenantId) {}

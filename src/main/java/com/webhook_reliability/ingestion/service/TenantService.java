package com.webhook_reliability.ingestion.service;

import com.webhook_reliability.common.entity.Tenant;
import com.webhook_reliability.common.repository.TenantRepository;
import com.webhook_reliability.ingestion.dto.CreateTenantRequest;
import com.webhook_reliability.security.ApiKeys;
import org.springframework.stereotype.Service;

@Service
public class TenantService {

    /** A newly registered tenant plus its plaintext API key, which is never retrievable again. */
    public record RegisteredTenant(Tenant tenant, String apiKey) {}

    private final TenantRepository tenantRepository;

    public TenantService(TenantRepository tenantRepository) {
        this.tenantRepository = tenantRepository;
    }

    public RegisteredTenant create(CreateTenantRequest request) {
        Tenant tenant = Tenant.create(
            request.tenantName(),
            request.idempotencyKeyFrom(),
            request.idempotencyKeyPath(),
            request.webhookUrl()
        );
        String apiKey = ApiKeys.generate();
        return new RegisteredTenant(tenantRepository.save(tenant, ApiKeys.hash(apiKey)), apiKey);
    }
}

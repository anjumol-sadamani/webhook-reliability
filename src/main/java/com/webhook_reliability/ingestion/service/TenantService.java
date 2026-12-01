package com.webhook_reliability.ingestion.service;

import com.webhook_reliability.common.entity.Tenant;
import com.webhook_reliability.common.repository.TenantRepository;
import com.webhook_reliability.ingestion.dto.CreateTenantRequest;
import org.springframework.stereotype.Service;

@Service
public class TenantService {

    private final TenantRepository tenantRepository;

    public TenantService(TenantRepository tenantRepository) {
        this.tenantRepository = tenantRepository;
    }

    public Tenant create(CreateTenantRequest request) {
        Tenant tenant = Tenant.create(
            request.tenantName(),
            request.idempotencyKeyFrom(),
            request.idempotencyKeyPath(),
            request.webhookUrl()
        );
        return tenantRepository.save(tenant);
    }
}
package com.webhook_reliability.investigation;

import org.springframework.stereotype.Service;

import java.util.UUID;

@Service
public class InvestigationService {

    private final InvestigationRepository repository;
    private final ClaudeClient claudeClient;

    public InvestigationService(InvestigationRepository repository, ClaudeClient claudeClient) {
        this.repository = repository;
        this.claudeClient = claudeClient;
    }

    public Diagnosis investigate(UUID tenantId, UUID deadLetterId) {
        FailureContext context = repository.findByIdAndTenantId(deadLetterId, tenantId)
            .orElseThrow(() -> new DeadLetterNotFoundException(deadLetterId));

        return claudeClient.diagnose(context);
    }
}
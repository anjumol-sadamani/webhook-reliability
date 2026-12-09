package com.webhook_reliability.unit;

import com.webhook_reliability.investigation.ClaudeClient;
import com.webhook_reliability.investigation.DeadLetterNotFoundException;
import com.webhook_reliability.investigation.Diagnosis;
import com.webhook_reliability.investigation.FailureContext;
import com.webhook_reliability.investigation.InvestigationRepository;
import com.webhook_reliability.investigation.InvestigationService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class InvestigationServiceTest {

    @Mock
    private InvestigationRepository repository;

    @Mock
    private ClaudeClient claudeClient;

    private InvestigationService service;

    @BeforeEach
    void setUp() {
        service = new InvestigationService(repository, claudeClient);
    }

    @Test
    void investigateReturnsDiagnosisForValidDeadLetter() {
        UUID tenantId = UUID.randomUUID();
        UUID deadLetterId = UUID.randomUUID();
        FailureContext context = new FailureContext(
            deadLetterId,
            "MAX_RETRIES_EXCEEDED",
            503,
            "Service Unavailable",
            15,
            Instant.now(),
            "acme-corp",
            "https://acme.com/webhook"
        );
        Diagnosis expectedDiagnosis = new Diagnosis(
            "Endpoint is down",
            "503 error after 15 attempts",
            true,
            "Contact tenant"
        );

        when(repository.findByIdAndTenantId(deadLetterId, tenantId)).thenReturn(Optional.of(context));
        when(claudeClient.diagnose(context)).thenReturn(expectedDiagnosis);

        Diagnosis result = service.investigate(tenantId, deadLetterId);

        assertThat(result).isEqualTo(expectedDiagnosis);
        verify(repository).findByIdAndTenantId(deadLetterId, tenantId);
        verify(claudeClient).diagnose(context);
    }

    @Test
    void investigateThrowsWhenDeadLetterNotFound() {
        UUID tenantId = UUID.randomUUID();
        UUID deadLetterId = UUID.randomUUID();
        when(repository.findByIdAndTenantId(deadLetterId, tenantId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.investigate(tenantId, deadLetterId))
            .isInstanceOf(DeadLetterNotFoundException.class)
            .hasMessageContaining(deadLetterId.toString());

        verify(repository).findByIdAndTenantId(deadLetterId, tenantId);
        verifyNoInteractions(claudeClient);
    }
}
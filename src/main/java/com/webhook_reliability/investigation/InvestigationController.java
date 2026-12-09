package com.webhook_reliability.investigation;

import com.webhook_reliability.security.TenantPrincipal;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/dead-letters")
public class InvestigationController {

    private static final Logger log = LoggerFactory.getLogger(InvestigationController.class);

    private final InvestigationService investigationService;

    public InvestigationController(InvestigationService investigationService) {
        this.investigationService = investigationService;
    }

    @PostMapping("/{id}/investigate")
    public ResponseEntity<Diagnosis> investigate(
            @AuthenticationPrincipal TenantPrincipal principal,
            @PathVariable UUID id) {
        Diagnosis diagnosis = investigationService.investigate(principal.tenantId(), id);
        return ResponseEntity.ok(diagnosis);
    }

    @ExceptionHandler(DeadLetterNotFoundException.class)
    public ResponseEntity<ErrorResponse> handleNotFound(DeadLetterNotFoundException ex) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
            .body(new ErrorResponse(HttpStatus.NOT_FOUND.value(), ex.getMessage()));
    }

    @ExceptionHandler(ClaudeApiException.class)
    public ResponseEntity<ErrorResponse> handleClaudeApiError(ClaudeApiException ex) {
        log.error("Claude API error: {}", ex.getInternalDetails(), ex);
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
            .body(new ErrorResponse(HttpStatus.SERVICE_UNAVAILABLE.value(), ex.getMessage()));
    }

    public record ErrorResponse(int status, String message) {}
}
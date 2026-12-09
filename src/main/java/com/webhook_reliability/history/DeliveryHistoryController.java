package com.webhook_reliability.history;

import com.webhook_reliability.investigation.DeadLetterNotFoundException;
import com.webhook_reliability.security.TenantPrincipal;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

/**
 * All endpoints are scoped to the tenant that owns the API key (X-API-Key).
 * The tenant is never taken from a query parameter.
 */
@RestController
@RequestMapping("/api/v1")
public class DeliveryHistoryController {

    private final DeliveryHistoryService service;

    public DeliveryHistoryController(DeliveryHistoryService service) {
        this.service = service;
    }

    @GetMapping("/deliveries")
    public ResponseEntity<PageResponse<DeliveryView>> listDeliveries(
            @AuthenticationPrincipal TenantPrincipal principal,
            @RequestParam(required = false) UUID eventId,
            @RequestParam(required = false) String status,
            @RequestParam(required = false) String cursor,
            @RequestParam(required = false) Integer limit) {
        return ResponseEntity.ok(service.findDeliveries(principal.tenantId(), eventId, status, cursor, limit));
    }

    @GetMapping("/dead-letters")
    public ResponseEntity<PageResponse<DeadLetterView>> listDeadLetters(
            @AuthenticationPrincipal TenantPrincipal principal,
            @RequestParam(required = false) String reason,
            @RequestParam(required = false) String cursor,
            @RequestParam(required = false) Integer limit) {
        return ResponseEntity.ok(service.findDeadLetters(principal.tenantId(), reason, cursor, limit));
    }

    /** The only endpoint that returns rawPayload. */
    @GetMapping("/dead-letters/{id}")
    public ResponseEntity<DeadLetterDetailView> getDeadLetter(
            @AuthenticationPrincipal TenantPrincipal principal,
            @PathVariable UUID id) {
        return ResponseEntity.ok(service.findDeadLetter(principal.tenantId(), id));
    }

    @PostMapping("/deliveries/{eventId}/retry")
    public ResponseEntity<DeliveryView> retry(
            @AuthenticationPrincipal TenantPrincipal principal,
            @PathVariable UUID eventId) {
        return ResponseEntity.accepted().body(service.retry(principal.tenantId(), eventId));
    }

    @ExceptionHandler(DeliveryNotFoundException.class)
    public ResponseEntity<ErrorResponse> handleNotFound(DeliveryNotFoundException ex) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
            .body(new ErrorResponse(HttpStatus.NOT_FOUND.value(), ex.getMessage()));
    }

    @ExceptionHandler(DeadLetterNotFoundException.class)
    public ResponseEntity<ErrorResponse> handleDeadLetterNotFound(DeadLetterNotFoundException ex) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
            .body(new ErrorResponse(HttpStatus.NOT_FOUND.value(), ex.getMessage()));
    }

    @ExceptionHandler(DeliveryNotRetryableException.class)
    public ResponseEntity<ErrorResponse> handleNotRetryable(DeliveryNotRetryableException ex) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
            .body(new ErrorResponse(HttpStatus.CONFLICT.value(), ex.getMessage()));
    }

    public record ErrorResponse(int status, String message) {}
}

package com.webhook_reliability.history;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1")
public class DeliveryHistoryController {

    private final DeliveryHistoryService service;

    public DeliveryHistoryController(DeliveryHistoryService service) {
        this.service = service;
    }

    @GetMapping("/deliveries")
    public ResponseEntity<PageResponse<DeliveryView>> listDeliveries(
            @RequestParam(required = false) UUID eventId,
            @RequestParam(required = false) UUID tenantId,
            @RequestParam(required = false) String status,
            @RequestParam(required = false) String cursor,
            @RequestParam(required = false) Integer limit) {
        return ResponseEntity.ok(service.findDeliveries(eventId, tenantId, status, cursor, limit));
    }

    @GetMapping("/dead-letters")
    public ResponseEntity<PageResponse<DeadLetterView>> listDeadLetters(
            @RequestParam(required = false) UUID tenantId,
            @RequestParam(required = false) String reason,
            @RequestParam(required = false) String cursor,
            @RequestParam(required = false) Integer limit) {
        return ResponseEntity.ok(service.findDeadLetters(tenantId, reason, cursor, limit));
    }

    @PostMapping("/deliveries/{eventId}/retry")
    public ResponseEntity<DeliveryView> retry(@PathVariable UUID eventId) {
        return ResponseEntity.accepted().body(service.retry(eventId));
    }

    @ExceptionHandler(DeliveryNotFoundException.class)
    public ResponseEntity<ErrorResponse> handleNotFound(DeliveryNotFoundException ex) {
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

package com.webhook_reliability.investigation;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/dead-letters")
public class InvestigationController {

    private final InvestigationService investigationService;

    public InvestigationController(InvestigationService investigationService) {
        this.investigationService = investigationService;
    }

    @PostMapping("/{id}/investigate")
    public ResponseEntity<Diagnosis> investigate(@PathVariable UUID id) {
        Diagnosis diagnosis = investigationService.investigate(id);
        return ResponseEntity.ok(diagnosis);
    }

    @ExceptionHandler(DeadLetterNotFoundException.class)
    public ResponseEntity<String> handleNotFound(DeadLetterNotFoundException ex) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(ex.getMessage());
    }
}
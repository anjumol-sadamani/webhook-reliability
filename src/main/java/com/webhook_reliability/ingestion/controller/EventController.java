package com.webhook_reliability.ingestion.controller;

import com.webhook_reliability.common.entity.Delivery;
import com.webhook_reliability.common.entity.Event;
import com.webhook_reliability.common.repository.DeliveryRepository;
import com.webhook_reliability.ingestion.dto.EventStatusResponse;
import com.webhook_reliability.ingestion.service.IngestionService;
import com.webhook_reliability.observability.CorrelationContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/events")
public class EventController {

    /** Response header carrying the correlation ID (the event ID) to grep for in logs. */
    public static final String CORRELATION_HEADER = "X-Correlation-Id";

    private static final Logger log = LoggerFactory.getLogger(EventController.class);

    private final IngestionService ingestionService;
    private final DeliveryRepository deliveryRepository;

    public EventController(IngestionService ingestionService, DeliveryRepository deliveryRepository) {
        this.ingestionService = ingestionService;
        this.deliveryRepository = deliveryRepository;
    }

    @PostMapping("/{tenantId}")
    public ResponseEntity<Void> ingest(
            @PathVariable UUID tenantId,
            @RequestHeader HttpHeaders headers,
            @RequestBody String rawBody) {
        Event event = ingestionService.ingest(tenantId, rawBody, headers);
        try (var ignored = CorrelationContext.open(event.id(), tenantId)) {
            log.info("Accepted event {} for tenant {}", event.id(), tenantId);
        }
        return ResponseEntity.accepted()
            .header(CORRELATION_HEADER, event.id().toString())
            .build();
    }

    @GetMapping("/{eventId}/status")
    public ResponseEntity<EventStatusResponse> getStatus(@PathVariable UUID eventId) {
        Delivery delivery = deliveryRepository.findByEventId(eventId)
            .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Event not found"));

        EventStatusResponse response = new EventStatusResponse(
            delivery.eventId(),
            delivery.status(),
            delivery.attemptCount(),
            delivery.lastStatusCode(),
            delivery.lastError(),
            delivery.nextRetryAt(),
            delivery.createdAt(),
            delivery.updatedAt()
        );

        return ResponseEntity.ok(response);
    }
}
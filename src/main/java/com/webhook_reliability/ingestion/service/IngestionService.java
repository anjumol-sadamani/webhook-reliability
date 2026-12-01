package com.webhook_reliability.ingestion.service;

import com.jayway.jsonpath.JsonPath;
import com.webhook_reliability.common.entity.Event;
import com.webhook_reliability.common.entity.IdempotencyKeyFrom;
import com.webhook_reliability.common.entity.Tenant;
import com.webhook_reliability.common.repository.EventRepository;
import com.webhook_reliability.common.repository.TenantRepository;
import org.springframework.http.HttpHeaders;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

@Service
public class IngestionService {

    private final EventRepository eventRepository;
    private final TenantRepository tenantRepository;

    public IngestionService(EventRepository eventRepository, TenantRepository tenantRepository) {
        this.eventRepository = eventRepository;
        this.tenantRepository = tenantRepository;
    }

    @Transactional
    public Event ingest(UUID tenantId, String rawBody, HttpHeaders headers) {
        Tenant tenant = tenantRepository.findById(tenantId)
            .orElseThrow(() -> new IllegalArgumentException("Tenant not found: " + tenantId));

        String idempotencyKey = extractIdempotencyKey(tenant, rawBody, headers);

        // Idempotency check
        Optional<Event> existing = eventRepository.findByTenantIdAndIdempotencyKey(tenantId, idempotencyKey);
        if (existing.isPresent()) {
            return existing.get();
        }

        // Save new event
        Event event = Event.create(tenantId, idempotencyKey, rawBody);
        return eventRepository.save(event);
    }

    private String extractIdempotencyKey(Tenant tenant, String rawBody, HttpHeaders headers) {
        if (tenant.idempotencyKeyFrom() == IdempotencyKeyFrom.HEADER) {
            String headerName = tenant.idempotencyKeyPath();
            String value = headers.getFirst(headerName);
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException("Missing required header: " + headerName);
            }
            return value;
        }

        // Default: extract from body using JSONPath
        Object value = JsonPath.read(rawBody, tenant.idempotencyKeyPath());
        if (value == null) {
            throw new IllegalArgumentException("Could not extract idempotency key using path: " + tenant.idempotencyKeyPath());
        }
        return value.toString();
    }
}
package com.webhook_reliability.unit;

import com.jayway.jsonpath.PathNotFoundException;
import com.webhook_reliability.common.entity.Event;
import com.webhook_reliability.common.entity.IdempotencyKeyFrom;
import com.webhook_reliability.common.entity.Tenant;
import com.webhook_reliability.common.repository.EventRepository;
import com.webhook_reliability.common.repository.TenantRepository;
import com.webhook_reliability.ingestion.service.IngestionService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpHeaders;

import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class IdempotencyKeyExtractionTest {

    @Mock
    private EventRepository eventRepository;

    @Mock
    private TenantRepository tenantRepository;

    private IngestionService ingestionService;

    @BeforeEach
    void setUp() {
        ingestionService = new IngestionService(eventRepository, tenantRepository);
    }

    @Test
    void extractsKeyFromBodyUsingJsonPath() {
        UUID tenantId = UUID.randomUUID();
        Tenant tenant = createTenant(tenantId, IdempotencyKeyFrom.BODY, "$.id");
        when(tenantRepository.findById(tenantId)).thenReturn(Optional.of(tenant));
        when(eventRepository.findByTenantIdAndIdempotencyKey(any(), any())).thenReturn(Optional.empty());
        when(eventRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        String body = """
            {"id": "abc-123", "type": "order.created"}
            """;

        ingestionService.ingest(tenantId, body, new HttpHeaders());

        ArgumentCaptor<Event> eventCaptor = ArgumentCaptor.forClass(Event.class);
        verify(eventRepository).save(eventCaptor.capture());
        assertThat(eventCaptor.getValue().idempotencyKey()).isEqualTo("abc-123");
    }

    @Test
    void extractsKeyFromNestedJsonPath() {
        UUID tenantId = UUID.randomUUID();
        Tenant tenant = createTenant(tenantId, IdempotencyKeyFrom.BODY, "$.data.eventId");
        when(tenantRepository.findById(tenantId)).thenReturn(Optional.of(tenant));
        when(eventRepository.findByTenantIdAndIdempotencyKey(any(), any())).thenReturn(Optional.empty());
        when(eventRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        String body = """
            {"data": {"eventId": "nested-xyz"}, "type": "test"}
            """;

        ingestionService.ingest(tenantId, body, new HttpHeaders());

        ArgumentCaptor<Event> eventCaptor = ArgumentCaptor.forClass(Event.class);
        verify(eventRepository).save(eventCaptor.capture());
        assertThat(eventCaptor.getValue().idempotencyKey()).isEqualTo("nested-xyz");
    }

    @Test
    void extractsKeyFromHeader() {
        UUID tenantId = UUID.randomUUID();
        Tenant tenant = createTenant(tenantId, IdempotencyKeyFrom.HEADER, "X-Idempotency-Key");
        when(tenantRepository.findById(tenantId)).thenReturn(Optional.of(tenant));
        when(eventRepository.findByTenantIdAndIdempotencyKey(any(), any())).thenReturn(Optional.empty());
        when(eventRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        HttpHeaders headers = new HttpHeaders();
        headers.add("X-Idempotency-Key", "header-value-456");

        ingestionService.ingest(tenantId, "{}", headers);

        ArgumentCaptor<Event> eventCaptor = ArgumentCaptor.forClass(Event.class);
        verify(eventRepository).save(eventCaptor.capture());
        assertThat(eventCaptor.getValue().idempotencyKey()).isEqualTo("header-value-456");
    }

    @Test
    void throwsWhenHeaderMissing() {
        UUID tenantId = UUID.randomUUID();
        Tenant tenant = createTenant(tenantId, IdempotencyKeyFrom.HEADER, "X-Idempotency-Key");
        when(tenantRepository.findById(tenantId)).thenReturn(Optional.of(tenant));

        assertThatThrownBy(() -> ingestionService.ingest(tenantId, "{}", new HttpHeaders()))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Missing required header: X-Idempotency-Key");
    }

    @Test
    void throwsWhenHeaderBlank() {
        UUID tenantId = UUID.randomUUID();
        Tenant tenant = createTenant(tenantId, IdempotencyKeyFrom.HEADER, "X-Idempotency-Key");
        when(tenantRepository.findById(tenantId)).thenReturn(Optional.of(tenant));

        HttpHeaders headers = new HttpHeaders();
        headers.add("X-Idempotency-Key", "   ");

        assertThatThrownBy(() -> ingestionService.ingest(tenantId, "{}", headers))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Missing required header: X-Idempotency-Key");
    }

    @Test
    void throwsWhenJsonPathNotFound() {
        UUID tenantId = UUID.randomUUID();
        Tenant tenant = createTenant(tenantId, IdempotencyKeyFrom.BODY, "$.missing");
        when(tenantRepository.findById(tenantId)).thenReturn(Optional.of(tenant));

        String body = """
            {"id": "abc", "type": "test"}
            """;

        assertThatThrownBy(() -> ingestionService.ingest(tenantId, body, new HttpHeaders()))
            .isInstanceOf(PathNotFoundException.class);
    }

    @Test
    void throwsWhenJsonMalformed() {
        UUID tenantId = UUID.randomUUID();
        Tenant tenant = createTenant(tenantId, IdempotencyKeyFrom.BODY, "$.id");
        when(tenantRepository.findById(tenantId)).thenReturn(Optional.of(tenant));

        String body = "{invalid json";

        assertThatThrownBy(() -> ingestionService.ingest(tenantId, body, new HttpHeaders()))
            .isInstanceOf(Exception.class); // JsonPath throws various exceptions for malformed JSON
    }

    private Tenant createTenant(UUID id, IdempotencyKeyFrom idempotencyKeyFrom, String idempotencyKeyPath) {
        return new Tenant(id, "test-tenant", idempotencyKeyFrom, idempotencyKeyPath, "https://example.com/webhook", null);
    }
}
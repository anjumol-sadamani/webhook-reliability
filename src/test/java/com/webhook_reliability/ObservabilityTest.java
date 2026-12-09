package com.webhook_reliability;

import com.fasterxml.jackson.databind.JsonNode;
import com.webhook_reliability.common.entity.Event;
import com.webhook_reliability.common.repository.EventRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.TestPropertySource;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

// Spring Boot turns metrics export off in @SpringBootTest contexts; opt Prometheus back in.
@TestPropertySource(properties = "management.prometheus.metrics.export.enabled=true")
class ObservabilityTest extends AbstractIntegrationTest {

    @Autowired
    private EventRepository eventRepository;

    @Test
    void healthReportsDatabaseAndKafkaUp() throws Exception {
        String body = restClient.get().uri("/actuator/health").retrieve().body(String.class);
        JsonNode json = objectMapper.readTree(body);

        assertThat(json.get("status").asText()).isEqualTo("UP");
        assertThat(json.at("/components/database/status").asText()).isEqualTo("UP");
        assertThat(json.at("/components/kafka/status").asText()).isEqualTo("UP");
        assertThat(json.at("/components/kafka/details/brokers").asInt()).isGreaterThan(0);
    }

    @Test
    void prometheusEndpointExposesDeliveryMetrics() {
        String scrape = restClient.get().uri("/actuator/prometheus").retrieve().body(String.class);

        assertThat(scrape)
            .contains("webhook_deliveries_attempted_total")
            .contains("webhook_deliveries_succeeded_total")
            .contains("webhook_deliveries_failed_total")
            .contains("webhook_retries_scheduled_total")
            .contains("webhook_dead_letters_total{")
            .contains("application=\"webhook-reliability\"");
    }

    @Test
    void ingestionReturnsEventIdAsCorrelationHeader() throws Exception {
        UUID tenantId = createTenant();

        ResponseEntity<Void> response = restClient.post()
            .uri("/api/v1/events/" + tenantId)
            .header("X-API-Key", apiKeyOf(tenantId))
            .contentType(MediaType.APPLICATION_JSON)
            .body("{\"id\": \"corr-1\", \"type\": \"t\"}")
            .retrieve()
            .toBodilessEntity();

        Event stored = eventRepository.findByTenantIdAndIdempotencyKey(tenantId, "corr-1").orElseThrow();
        assertThat(response.getHeaders().getFirst("X-Correlation-Id")).isEqualTo(stored.id().toString());
    }
}

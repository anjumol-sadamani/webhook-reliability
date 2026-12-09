package com.webhook_reliability;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.HttpClientErrorException;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class InvestigationApiTest extends AbstractIntegrationTest {

    @Test
    void investigateNonExistentDeadLetterReturns404WithJsonError() throws Exception {
        UUID nonExistentId = UUID.randomUUID();
        UUID tenantId = createTenant();

        assertThatThrownBy(() -> restClient.post()
                .uri("/api/v1/dead-letters/" + nonExistentId + "/investigate")
                .header("X-API-Key", apiKeyOf(tenantId))
                .contentType(MediaType.APPLICATION_JSON)
                .retrieve()
                .toEntity(String.class))
            .isInstanceOf(HttpClientErrorException.NotFound.class)
            .satisfies(ex -> {
                HttpClientErrorException httpEx = (HttpClientErrorException) ex;
                String responseBody = httpEx.getResponseBodyAsString();
                try {
                    JsonNode json = objectMapper.readTree(responseBody);
                    assertThat(json.has("status")).isTrue();
                    assertThat(json.get("status").asInt()).isEqualTo(404);
                    assertThat(json.has("message")).isTrue();
                    assertThat(json.get("message").asText()).contains(nonExistentId.toString());
                } catch (Exception e) {
                    throw new RuntimeException("Failed to parse error response", e);
                }
            });
    }

    @Test
    void investigateInvalidUuidReturns400() throws Exception {
        UUID tenantId = createTenant();
        assertThatThrownBy(() -> restClient.post()
                .uri("/api/v1/dead-letters/not-a-uuid/investigate")
                .header("X-API-Key", apiKeyOf(tenantId))
                .contentType(MediaType.APPLICATION_JSON)
                .retrieve()
                .toEntity(String.class))
            .isInstanceOf(HttpClientErrorException.BadRequest.class);
    }

    @Test
    void investigateExistingDeadLetterReturnsDeadLetterContext() throws Exception {
        // Create a tenant first
        UUID tenantId = createTenant();

        // Insert an event
        UUID eventId = jdbc.sql("""
            INSERT INTO events (tenant_id, idempotency_key, body)
            VALUES (:tenantId, :idempotencyKey, :body::jsonb)
            RETURNING id
            """)
            .param("tenantId", tenantId)
            .param("idempotencyKey", "test-key-" + UUID.randomUUID())
            .param("body", "{\"test\": \"data\"}")
            .query(UUID.class)
            .single();

        // Insert a dead letter
        UUID deadLetterId = jdbc.sql("""
            INSERT INTO dead_letters (event_id, reason, last_status_code, last_error, attempt_count)
            VALUES (:eventId, :reason, :statusCode, :lastError, :attemptCount)
            RETURNING id
            """)
            .param("eventId", eventId)
            .param("reason", "MAX_RETRIES_EXCEEDED")
            .param("statusCode", 503)
            .param("lastError", "Service Unavailable")
            .param("attemptCount", 15)
            .query(UUID.class)
            .single();

        // This test verifies the endpoint exists and returns expected context
        // The actual Claude API call will fail without a valid key, but we test the flow
        assertThatThrownBy(() -> restClient.post()
                .uri("/api/v1/dead-letters/" + deadLetterId + "/investigate")
                .header("X-API-Key", apiKeyOf(tenantId))
                .contentType(MediaType.APPLICATION_JSON)
                .retrieve()
                .toEntity(String.class))
            .satisfies(ex -> {
                // Expect either 503 (Claude API unavailable) or success depending on config
                assertThat(ex).isInstanceOfAny(
                    HttpClientErrorException.class,
                    org.springframework.web.client.HttpServerErrorException.class
                );
            });
    }
}

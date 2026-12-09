package com.webhook_reliability;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.HttpClientErrorException;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DeliveryHistoryApiTest extends AbstractIntegrationTest {

    // --- GET /api/v1/deliveries ---

    @Test
    void listDeliveriesIsScopedToTheApiKeysTenant() throws Exception {
        UUID tenantA = createTenant();
        UUID tenantB = createTenant();
        UUID eventA = insertEvent(tenantA);
        insertDelivery(insertEvent(tenantB), "pending", 0);
        insertDelivery(eventA, "pending", 0);

        JsonNode json = getJson(tenantA, "/api/v1/deliveries");

        assertThat(json).hasSize(1);
        assertThat(json.get(0).get("eventId").asText()).isEqualTo(eventA.toString());
        assertThat(json.get(0).get("tenantId").asText()).isEqualTo(tenantA.toString());
    }

    @Test
    void listDeliveriesFiltersByStatusCaseInsensitively() throws Exception {
        UUID tenantId = createTenant();
        UUID failedEvent = insertEvent(tenantId);
        insertDelivery(insertEvent(tenantId), "delivered", 1);
        insertDelivery(failedEvent, "failed", 15);

        JsonNode json = getJson(tenantId, "/api/v1/deliveries?status=FAILED");

        assertThat(json).hasSize(1);
        assertThat(json.get(0).get("eventId").asText()).isEqualTo(failedEvent.toString());
        assertThat(json.get(0).get("status").asText()).isEqualTo("failed");
        assertThat(json.get(0).get("attemptCount").asInt()).isEqualTo(15);
    }

    @Test
    void listDeliveriesFiltersByEventAndCombinesFilters() throws Exception {
        UUID tenantId = createTenant();
        UUID eventId = insertEvent(tenantId);
        insertDelivery(eventId, "pending", 2);
        insertDelivery(insertEvent(tenantId), "pending", 0);

        assertThat(getJson(tenantId, "/api/v1/deliveries?eventId=" + eventId)).hasSize(1);
        assertThat(getJson(tenantId, "/api/v1/deliveries?eventId=" + eventId + "&status=pending")).hasSize(1);
        assertThat(getJson(tenantId, "/api/v1/deliveries?eventId=" + eventId + "&status=delivered")).isEmpty();
    }

    @Test
    void listDeliveriesRespectsLimit() throws Exception {
        UUID tenantId = createTenant();
        for (int i = 0; i < 3; i++) {
            insertDelivery(insertEvent(tenantId), "pending", 0);
        }

        assertThat(getJson(tenantId, "/api/v1/deliveries?limit=2")).hasSize(2);
    }

    @Test
    void listDeliveriesRejectsInvalidStatusAndLimit() throws Exception {
        UUID tenantId = createTenant();
        assertBadRequest(tenantId, "/api/v1/deliveries?status=bogus");
        assertBadRequest(tenantId, "/api/v1/deliveries?limit=0");
        assertBadRequest(tenantId, "/api/v1/deliveries?limit=501");
        assertBadRequest(tenantId, "/api/v1/deliveries?eventId=not-a-uuid");
    }

    // --- GET /api/v1/dead-letters ---

    @Test
    void listDeadLettersIsScopedToTenantFiltersByReasonAndOmitsEventless() throws Exception {
        UUID tenantA = createTenant();
        UUID tenantB = createTenant();
        UUID eventA = insertEvent(tenantA);
        insertDeadLetter(eventA, "MAX_RETRIES_EXCEEDED");
        insertDeadLetter(insertEvent(tenantA), "TENANT_NOT_FOUND");
        insertDeadLetter(insertEvent(tenantB), "TENANT_NOT_FOUND");
        insertDeadLetter(null, "DESERIALIZATION"); // belongs to no tenant

        assertThat(getJson(tenantA, "/api/v1/dead-letters")).hasSize(2);

        JsonNode byReason = getJson(tenantA, "/api/v1/dead-letters?reason=max_retries_exceeded");
        assertThat(byReason).hasSize(1);
        assertThat(byReason.get(0).get("eventId").asText()).isEqualTo(eventA.toString());
        assertThat(byReason.get(0).get("tenantId").asText()).isEqualTo(tenantA.toString());

        assertThat(getJson(tenantA, "/api/v1/dead-letters?reason=deserialization")).isEmpty();
    }

    @Test
    void listDeadLettersRejectsInvalidReason() throws Exception {
        UUID tenantId = createTenant();
        assertBadRequest(tenantId, "/api/v1/dead-letters?reason=bogus");
    }

    // --- POST /api/v1/deliveries/{eventId}/retry ---

    @Test
    void retryFailedDeliveryResetsToPendingWithFreshBudget() throws Exception {
        UUID tenantId = createTenant();
        UUID eventId = insertEvent(tenantId);
        insertDelivery(eventId, "failed", 15);
        insertDeadLetter(eventId, "MAX_RETRIES_EXCEEDED");

        ResponseEntity<String> response = restClient.post()
            .uri("/api/v1/deliveries/" + eventId + "/retry")
            .header("X-API-Key", apiKeyOf(tenantId))
            .retrieve()
            .toEntity(String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        JsonNode json = objectMapper.readTree(response.getBody());
        assertThat(json.get("eventId").asText()).isEqualTo(eventId.toString());
        assertThat(json.get("status").asText()).isEqualTo("pending");
        assertThat(json.get("attemptCount").asInt()).isZero();

        // Dead letter is kept as audit trail
        Integer deadLetters = jdbc.sql("SELECT COUNT(*) FROM dead_letters WHERE event_id = :eventId")
            .param("eventId", eventId)
            .query(Integer.class)
            .single();
        assertThat(deadLetters).isEqualTo(1);
    }

    @Test
    void retryNonFailedDeliveryReturns409() throws Exception {
        UUID tenantId = createTenant();
        UUID deliveredEvent = insertEvent(tenantId);
        insertDelivery(deliveredEvent, "delivered", 1);

        assertThatThrownBy(() -> restClient.post()
                .uri("/api/v1/deliveries/" + deliveredEvent + "/retry")
                .header("X-API-Key", apiKeyOf(tenantId))
                .retrieve()
                .toEntity(String.class))
            .isInstanceOf(HttpClientErrorException.Conflict.class)
            .satisfies(ex -> {
                JsonNode json = objectMapper.readTree(((HttpClientErrorException) ex).getResponseBodyAsString());
                assertThat(json.get("status").asInt()).isEqualTo(409);
                assertThat(json.get("message").asText()).contains("delivered");
            });

        String status = jdbc.sql("SELECT status FROM deliveries WHERE event_id = :eventId")
            .param("eventId", deliveredEvent)
            .query(String.class)
            .single();
        assertThat(status).isEqualTo("delivered");
    }

    @Test
    void retryUnknownDeliveryReturns404() throws Exception {
        UUID unknown = UUID.randomUUID();
        UUID tenantId = createTenant();

        assertThatThrownBy(() -> restClient.post()
                .uri("/api/v1/deliveries/" + unknown + "/retry")
                .header("X-API-Key", apiKeyOf(tenantId))
                .retrieve()
                .toEntity(String.class))
            .isInstanceOf(HttpClientErrorException.NotFound.class)
            .satisfies(ex -> {
                JsonNode json = objectMapper.readTree(((HttpClientErrorException) ex).getResponseBodyAsString());
                assertThat(json.get("status").asInt()).isEqualTo(404);
                assertThat(json.get("message").asText()).contains(unknown.toString());
            });
    }

    // --- helpers ---

    private JsonNode getJson(UUID tenantId, String uri) throws Exception {
        ResponseEntity<String> response = restClient.get()
            .uri(uri)
            .header("X-API-Key", apiKeyOf(tenantId))
            .retrieve()
            .toEntity(String.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        return objectMapper.readTree(response.getBody()).get("items");
    }

    private void assertBadRequest(UUID tenantId, String uri) {
        assertThatThrownBy(() -> restClient.get().uri(uri).header("X-API-Key", apiKeyOf(tenantId))
                .retrieve().toEntity(String.class))
            .isInstanceOf(HttpClientErrorException.BadRequest.class);
    }

    private UUID insertEvent(UUID tenantId) {
        return jdbc.sql("""
            INSERT INTO events (tenant_id, idempotency_key, body)
            VALUES (:tenantId, :idempotencyKey, :body::jsonb)
            RETURNING id
            """)
            .param("tenantId", tenantId)
            .param("idempotencyKey", "key-" + UUID.randomUUID())
            .param("body", "{\"test\": \"data\"}")
            .query(UUID.class)
            .single();
    }

    // next_retry_at is set in the future so the RetryScheduler doesn't touch test rows
    private void insertDelivery(UUID eventId, String status, int attemptCount) {
        jdbc.sql("""
            INSERT INTO deliveries (event_id, status, attempt_count, next_retry_at)
            VALUES (:eventId, :status, :attemptCount, now() + interval '1 hour')
            """)
            .param("eventId", eventId)
            .param("status", status)
            .param("attemptCount", attemptCount)
            .update();
    }

    private void insertDeadLetter(UUID eventId, String reason) {
        jdbc.sql("""
            INSERT INTO dead_letters (event_id, reason, last_error, attempt_count)
            VALUES (:eventId, :reason, 'boom', 0)
            """)
            .param("eventId", eventId)
            .param("reason", reason)
            .update();
    }
}

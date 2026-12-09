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

class TenantApiTest extends AbstractIntegrationTest {

    @Test
    void registerTenantCreatesTenant() throws Exception {
        String requestBody = """
            {
                "tenantName": "my-webhook",
                "idempotencyKeyFrom": "BODY",
                "idempotencyKeyPath": "$.id",
                "webhookUrl": "https://example.com/webhook"
            }
            """;

        ResponseEntity<String> response = restClient.post()
            .uri("/api/v1/tenants/register")
            .contentType(MediaType.APPLICATION_JSON)
            .body(requestBody)
            .retrieve()
            .toEntity(String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getHeaders().getLocation()).isNotNull();

        JsonNode json = objectMapper.readTree(response.getBody());
        assertThat(json.has("tenantId")).isTrue();
        assertThat(json.has("ingestionUrl")).isTrue();
        assertThat(json.get("apiKey").asText()).startsWith("whk_");

        UUID tenantId = UUID.fromString(json.get("tenantId").asText());

        // Verify tenant was persisted in DB
        Integer count = jdbc.sql("SELECT COUNT(*) FROM tenants WHERE id = :id")
            .param("id", tenantId)
            .query(Integer.class)
            .single();
        assertThat(count).isEqualTo(1);
    }

    @Test
    void registerTenantWithMissingNameReturns400() {
        String requestBody = """
            {
                "idempotencyKeyFrom": "BODY",
                "idempotencyKeyPath": "$.id",
                "webhookUrl": "https://example.com/webhook"
            }
            """;

        assertThatThrownBy(() -> restClient.post()
                .uri("/api/v1/tenants/register")
                .contentType(MediaType.APPLICATION_JSON)
                .body(requestBody)
                .retrieve()
                .toEntity(String.class))
            .isInstanceOf(HttpClientErrorException.BadRequest.class);
    }

    @Test
    void registerTenantWithMissingIdempotencyKeyFromReturns400() {
        String requestBody = """
            {
                "tenantName": "my-webhook",
                "idempotencyKeyPath": "$.id",
                "webhookUrl": "https://example.com/webhook"
            }
            """;

        assertThatThrownBy(() -> restClient.post()
                .uri("/api/v1/tenants/register")
                .contentType(MediaType.APPLICATION_JSON)
                .body(requestBody)
                .retrieve()
                .toEntity(String.class))
            .isInstanceOf(HttpClientErrorException.BadRequest.class);
    }

    @Test
    void registerTenantWithInvalidIdempotencyKeyFromReturns400() {
        String requestBody = """
            {
                "tenantName": "my-webhook",
                "idempotencyKeyFrom": "INVALID_VALUE",
                "idempotencyKeyPath": "$.id",
                "webhookUrl": "https://example.com/webhook"
            }
            """;

        assertThatThrownBy(() -> restClient.post()
                .uri("/api/v1/tenants/register")
                .contentType(MediaType.APPLICATION_JSON)
                .body(requestBody)
                .retrieve()
                .toEntity(String.class))
            .isInstanceOf(HttpClientErrorException.BadRequest.class);
    }

    @Test
    void registerTenantWithHeaderModeCreatesTenant() throws Exception {
        String requestBody = """
            {
                "tenantName": "header-mode-tenant",
                "idempotencyKeyFrom": "HEADER",
                "idempotencyKeyPath": "X-Idempotency-Key",
                "webhookUrl": "https://example.com/webhook"
            }
            """;

        ResponseEntity<String> response = restClient.post()
            .uri("/api/v1/tenants/register")
            .contentType(MediaType.APPLICATION_JSON)
            .body(requestBody)
            .retrieve()
            .toEntity(String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        JsonNode json = objectMapper.readTree(response.getBody());
        UUID tenantId = UUID.fromString(json.get("tenantId").asText());

        // Verify tenant was persisted with HEADER mode
        String idempotencyKeyFrom = jdbc.sql("SELECT idempotency_key_from FROM tenants WHERE id = :id")
            .param("id", tenantId)
            .query(String.class)
            .single();
        assertThat(idempotencyKeyFrom).isEqualTo("HEADER");
    }
}
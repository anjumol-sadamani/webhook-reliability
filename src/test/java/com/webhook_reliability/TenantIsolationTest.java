package com.webhook_reliability;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** API-key authentication and tenant isolation outside the history endpoints. */
@AutoConfigureMockMvc
class TenantIsolationTest extends AbstractIntegrationTest {

    @Autowired
    MockMvc mvc;

    @Test
    void registrationIsPublicAndReturnsTheKeyOnceStoredOnlyAsHash() throws Exception {
        String body = """
            {"tenantName":"t","idempotencyKeyFrom":"BODY","idempotencyKeyPath":"$.id","webhookUrl":"https://example.com/w"}
            """;

        String response = mvc.perform(post("/api/v1/tenants/register").contentType(MediaType.APPLICATION_JSON).content(body))
            .andExpect(status().isCreated())
            .andReturn().getResponse().getContentAsString();
        JsonNode json = objectMapper.readTree(response);
        String apiKey = json.get("apiKey").asText();
        UUID tenantId = UUID.fromString(json.get("tenantId").asText());

        assertThat(apiKey).startsWith("whk_").hasSizeGreaterThan(40);
        String stored = jdbc.sql("SELECT api_key_hash FROM tenants WHERE id = :id").param("id", tenantId)
            .query(String.class).single();
        assertThat(stored).isNotEqualTo(apiKey).doesNotContain(apiKey).hasSize(64);

        // the issued key authenticates
        mvc.perform(get("/api/v1/deliveries").header("X-API-Key", apiKey)).andExpect(status().isOk());
    }

    @Test
    void eachRegistrationGetsADistinctKey() throws Exception {
        UUID a = createTenant();
        UUID b = createTenant();
        assertThat(apiKeyOf(a)).isNotEqualTo(apiKeyOf(b));
    }

    @Test
    void eventStatusIsScopedToTheOwningTenant() throws Exception {
        UUID a = createTenant();
        UUID b = createTenant();
        UUID eventB = jdbc.sql("""
            INSERT INTO events (tenant_id, idempotency_key, body) VALUES (:t, 'k', '{}'::jsonb) RETURNING id
            """).param("t", b).query(UUID.class).single();
        jdbc.sql("INSERT INTO deliveries (event_id, next_retry_at) VALUES (:e, now() + interval '1 hour')")
            .param("e", eventB).update();

        mvc.perform(get("/api/v1/events/" + eventB + "/status").header("X-API-Key", apiKeyOf(b)))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.eventId").value(eventB.toString()));
        mvc.perform(get("/api/v1/events/" + eventB + "/status").header("X-API-Key", apiKeyOf(a)))
            .andExpect(status().isNotFound());
        mvc.perform(get("/api/v1/events/" + eventB + "/status")).andExpect(status().isUnauthorized());
    }

    @Test
    void investigateIsScopedToTheOwningTenant() throws Exception {
        UUID a = createTenant();
        UUID b = createTenant();
        UUID eventB = jdbc.sql("""
            INSERT INTO events (tenant_id, idempotency_key, body) VALUES (:t, 'k', '{}'::jsonb) RETURNING id
            """).param("t", b).query(UUID.class).single();
        UUID deadLetterB = jdbc.sql("""
            INSERT INTO dead_letters (event_id, reason, attempt_count) VALUES (:e, 'MAX_RETRIES_EXCEEDED', 15) RETURNING id
            """).param("e", eventB).query(UUID.class).single();

        // tenant A cannot even learn that B's dead letter exists, and Claude is never called for it
        mvc.perform(post("/api/v1/dead-letters/" + deadLetterB + "/investigate").header("X-API-Key", apiKeyOf(a)))
            .andExpect(status().isNotFound());
        mvc.perform(post("/api/v1/dead-letters/" + deadLetterB + "/investigate"))
            .andExpect(status().isUnauthorized());
    }

    @Test
    void ingestRequiresAKeyMatchingThePathTenant() throws Exception {
        UUID a = createTenant();
        UUID b = createTenant();
        String event = "{\"id\":\"evt-1\"}";

        mvc.perform(post("/api/v1/events/" + a).contentType(MediaType.APPLICATION_JSON).content(event))
            .andExpect(status().isUnauthorized());
        mvc.perform(post("/api/v1/events/" + a).header("X-API-Key", apiKeyOf(b))
                .contentType(MediaType.APPLICATION_JSON).content(event))
            .andExpect(status().isForbidden())
            .andExpect(jsonPath("$.status").value(403));
        mvc.perform(post("/api/v1/events/" + a).header("X-API-Key", apiKeyOf(a))
                .contentType(MediaType.APPLICATION_JSON).content(event))
            .andExpect(status().isAccepted());
    }
}

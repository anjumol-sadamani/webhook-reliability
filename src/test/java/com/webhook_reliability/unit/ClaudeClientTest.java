package com.webhook_reliability.unit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.webhook_reliability.investigation.ClaudeClient;
import com.webhook_reliability.investigation.Diagnosis;
import com.webhook_reliability.investigation.FailureContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.header;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

class ClaudeClientTest {

    private ClaudeClient claudeClient;
    private MockRestServiceServer mockServer;
    private ObjectMapper objectMapper;

    private static final String API_KEY = "test-api-key";
    private static final String MODEL = "claude-sonnet-4-20250514";

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper();
        RestClient.Builder builder = RestClient.builder();
        mockServer = MockRestServiceServer.bindTo(builder).build();
        claudeClient = new ClaudeClient(builder, objectMapper, API_KEY, MODEL);
    }

    @Test
    void diagnoseReturnsValidDiagnosis() {
        FailureContext context = new FailureContext(
            UUID.randomUUID(),
            "MAX_RETRIES_EXCEEDED",
            503,
            "Service Unavailable",
            15,
            Instant.now(),
            "acme-corp",
            "https://acme.com/webhook"
        );

        String claudeResponse = """
            {
              "content": [{
                "type": "text",
                "text": "{\\"diagnosis\\": \\"The webhook endpoint is returning 503 Service Unavailable\\", \\"evidence\\": \\"HTTP 503 after 15 attempts\\", \\"retryable\\": true, \\"recommendedAction\\": \\"Check if the tenant endpoint is healthy\\"}"
              }],
              "model": "claude-sonnet-4-20250514",
              "stop_reason": "end_turn"
            }
            """;

        mockServer.expect(requestTo("https://api.anthropic.com/v1/messages"))
            .andExpect(method(HttpMethod.POST))
            .andExpect(header("x-api-key", API_KEY))
            .andExpect(header("anthropic-version", "2023-06-01"))
            .andRespond(withSuccess(claudeResponse, MediaType.APPLICATION_JSON));

        Diagnosis diagnosis = claudeClient.diagnose(context);

        assertThat(diagnosis.diagnosis()).isEqualTo("The webhook endpoint is returning 503 Service Unavailable");
        assertThat(diagnosis.evidence()).isEqualTo("HTTP 503 after 15 attempts");
        assertThat(diagnosis.retryable()).isTrue();
        assertThat(diagnosis.recommendedAction()).isEqualTo("Check if the tenant endpoint is healthy");
        mockServer.verify();
    }

    @Test
    void diagnoseHandlesNullFieldsInContext() {
        FailureContext context = new FailureContext(
            UUID.randomUUID(),
            "DESERIALIZATION",
            null,
            null,
            0,
            Instant.now(),
            null,
            null
        );

        String claudeResponse = """
            {
              "content": [{
                "type": "text",
                "text": "{\\"diagnosis\\": \\"Message deserialization failed\\", \\"evidence\\": \\"No event data available\\", \\"retryable\\": false, \\"recommendedAction\\": \\"Check raw payload in dead_letters table\\"}"
              }],
              "model": "claude-sonnet-4-20250514",
              "stop_reason": "end_turn"
            }
            """;

        mockServer.expect(requestTo("https://api.anthropic.com/v1/messages"))
            .andExpect(method(HttpMethod.POST))
            .andRespond(withSuccess(claudeResponse, MediaType.APPLICATION_JSON));

        Diagnosis diagnosis = claudeClient.diagnose(context);

        assertThat(diagnosis.diagnosis()).isEqualTo("Message deserialization failed");
        assertThat(diagnosis.retryable()).isFalse();
        mockServer.verify();
    }

    @Test
    void diagnoseThrowsOnInvalidResponse() {
        FailureContext context = new FailureContext(
            UUID.randomUUID(),
            "MAX_RETRIES_EXCEEDED",
            500,
            "Error",
            5,
            Instant.now(),
            "tenant",
            "https://example.com"
        );

        String invalidResponse = """
            {
              "content": [{
                "type": "text",
                "text": "This is not valid JSON"
              }]
            }
            """;

        mockServer.expect(requestTo("https://api.anthropic.com/v1/messages"))
            .andExpect(method(HttpMethod.POST))
            .andRespond(withSuccess(invalidResponse, MediaType.APPLICATION_JSON));

        assertThatThrownBy(() -> claudeClient.diagnose(context))
            .isInstanceOf(RuntimeException.class)
            .hasMessageContaining("Failed to parse Claude response");
        mockServer.verify();
    }
}
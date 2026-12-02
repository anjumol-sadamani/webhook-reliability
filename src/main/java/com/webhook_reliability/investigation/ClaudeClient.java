package com.webhook_reliability.investigation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.List;
import java.util.Map;

@Component
public class ClaudeClient {

    private final RestClient restClient;
    private final ObjectMapper objectMapper;
    private final String model;

    public ClaudeClient(
            RestClient.Builder restClientBuilder,
            ObjectMapper objectMapper,
            @Value("${claude.api-key}") String apiKey,
            @Value("${claude.model:claude-sonnet-4-20250514}") String model) {
        this.restClient = restClientBuilder
            .baseUrl("https://api.anthropic.com")
            .defaultHeader("x-api-key", apiKey)
            .defaultHeader("anthropic-version", "2023-06-01")
            .build();
        this.objectMapper = objectMapper;
        this.model = model;
    }

    public Diagnosis diagnose(FailureContext context) {
        String prompt = buildPrompt(context);

        Map<String, Object> request = Map.of(
            "model", model,
            "max_tokens", 1024,
            "messages", List.of(
                Map.of("role", "user", "content", prompt)
            )
        );

        String responseBody = restClient.post()
            .uri("/v1/messages")
            .contentType(MediaType.APPLICATION_JSON)
            .body(request)
            .retrieve()
            .body(String.class);

        return parseResponse(responseBody);
    }

    private String buildPrompt(FailureContext context) {
        return """
            You are diagnosing a webhook delivery failure. Analyze the following context and respond with ONLY a JSON object (no markdown, no explanation).

            Context:
            - Dead Letter ID: %s
            - Failure Reason: %s
            - HTTP Status Code: %s
            - Error Message: %s
            - Attempt Count: %d
            - Failed At: %s
            - Tenant Name: %s
            - Webhook URL: %s

            Respond with this exact JSON structure:
            {
              "diagnosis": "Brief explanation of what likely went wrong",
              "evidence": "Specific data points from the context that support your diagnosis",
              "retryable": true or false,
              "recommendedAction": "What the operator should do next"
            }
            """.formatted(
                context.deadLetterId(),
                context.reason(),
                context.lastStatusCode() != null ? context.lastStatusCode() : "N/A",
                context.lastError() != null ? context.lastError() : "N/A",
                context.attemptCount(),
                context.failedAt(),
                context.tenantName() != null ? context.tenantName() : "Unknown",
                context.webhookUrl() != null ? context.webhookUrl() : "Unknown"
            );
    }

    private Diagnosis parseResponse(String responseBody) {
        try {
            JsonNode root = objectMapper.readTree(responseBody);
            JsonNode content = root.path("content").get(0);
            String text = content.path("text").asText();

            // Parse the JSON from Claude's response
            JsonNode diagnosis = objectMapper.readTree(text);
            return new Diagnosis(
                diagnosis.path("diagnosis").asText(),
                diagnosis.path("evidence").asText(),
                diagnosis.path("retryable").asBoolean(),
                diagnosis.path("recommendedAction").asText()
            );
        } catch (Exception e) {
            throw new RuntimeException("Failed to parse Claude response: " + e.getMessage(), e);
        }
    }
}
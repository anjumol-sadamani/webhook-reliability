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

    // Tool definition - tells Claude the exact structure we want
    private static final Map<String, Object> DIAGNOSE_TOOL = Map.of(
        "name", "diagnose_failure",
        "description", "Return a structured diagnosis for a webhook delivery failure",
        "input_schema", Map.of(
            "type", "object",
            "properties", Map.of(
                "diagnosis", Map.of(
                    "type", "string",
                    "description", "Brief explanation of what likely went wrong"
                ),
                "evidence", Map.of(
                    "type", "string",
                    "description", "Specific data points from the context that support your diagnosis"
                ),
                "retryable", Map.of(
                    "type", "boolean",
                    "description", "Whether the delivery could succeed if retried"
                ),
                "recommendedAction", Map.of(
                    "type", "string",
                    "description", "What the operator should do next"
                )
            ),
            "required", List.of("diagnosis", "evidence", "retryable", "recommendedAction")
        )
    );

    public ClaudeClient(
            RestClient.Builder restClientBuilder,
            ObjectMapper objectMapper,
            @Value("${claude.api-key}") String apiKey,
            @Value("${claude.model:claude-sonnet-5-5}") String model) {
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
            "tools", List.of(DIAGNOSE_TOOL),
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

        return parseToolResponse(responseBody);
    }

    private String buildPrompt(FailureContext context) {
        return """
            Diagnose this webhook delivery failure:

            - Dead Letter ID: %s
            - Failure Reason: %s
            - HTTP Status Code: %s
            - Error Message: %s
            - Attempt Count: %d
            - Failed At: %s
            - Tenant Name: %s
            - Webhook URL: %s

            Analyze the failure and use the diagnose_failure tool to return your findings.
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

    private Diagnosis parseToolResponse(String responseBody) {
        try {
            JsonNode root = objectMapper.readTree(responseBody);

            // Find the tool_use content block
            JsonNode content = root.path("content");
            for (JsonNode block : content) {
                if ("tool_use".equals(block.path("type").asText())) {
                    JsonNode input = block.path("input");
                    return new Diagnosis(
                        input.path("diagnosis").asText(),
                        input.path("evidence").asText(),
                        input.path("retryable").asBoolean(),
                        input.path("recommendedAction").asText()
                    );
                }
            }
            throw new RuntimeException("No tool_use block found in response");
        } catch (Exception e) {
            throw new RuntimeException("Failed to parse Claude response: " + e.getMessage(), e);
        }
    }
}
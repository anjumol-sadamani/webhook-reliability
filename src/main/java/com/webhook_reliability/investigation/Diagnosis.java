package com.webhook_reliability.investigation;

public record Diagnosis(
    String diagnosis,
    String evidence,
    boolean retryable,
    String recommendedAction
) {}
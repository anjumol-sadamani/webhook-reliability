package com.webhook_reliability.investigation;

public class ClaudeApiException extends RuntimeException {

    private final String internalDetails;

    public ClaudeApiException(String userMessage, String internalDetails) {
        super(userMessage);
        this.internalDetails = internalDetails;
    }

    public ClaudeApiException(String userMessage, String internalDetails, Throwable cause) {
        super(userMessage, cause);
        this.internalDetails = internalDetails;
    }

    public String getInternalDetails() {
        return internalDetails;
    }
}

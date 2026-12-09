package com.webhook_reliability.history;

import java.util.UUID;

public class DeliveryNotRetryableException extends RuntimeException {

    public DeliveryNotRetryableException(UUID eventId, String status) {
        super("Delivery for event " + eventId + " is '" + status + "'; only 'failed' deliveries can be retried");
    }
}

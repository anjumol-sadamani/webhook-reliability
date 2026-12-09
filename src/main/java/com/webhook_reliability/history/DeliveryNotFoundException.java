package com.webhook_reliability.history;

import java.util.UUID;

public class DeliveryNotFoundException extends RuntimeException {

    public DeliveryNotFoundException(UUID eventId) {
        super("Delivery not found for event: " + eventId);
    }
}

package com.webhook_reliability.observability;

import org.slf4j.MDC;

import java.util.UUID;

/**
 * Puts the correlation ID (and tenant ID) into the logging MDC so every log line
 * written while handling one event carries the same identifiers.
 *
 * The correlation ID is the event's platform-generated UUID. It is already carried
 * through every stage (DB row, Kafka message, delivery row, webhook-id header), so
 * ingestion, the outbox publisher, the delivery worker and the retry scheduler can
 * all rebuild it without any extra storage or message-schema change.
 *
 * Usage: {@code try (var ignored = CorrelationContext.open(eventId, tenantId)) { ... }}
 */
public final class CorrelationContext {

    public static final String CORRELATION_ID = "correlationId";
    public static final String TENANT_ID = "tenantId";

    private CorrelationContext() {
    }

    /** Restores the previous MDC state on close. */
    public interface Scope extends AutoCloseable {
        @Override
        void close();
    }

    public static Scope open(UUID eventId, UUID tenantId) {
        MDC.MDCCloseable correlation = eventId != null
            ? MDC.putCloseable(CORRELATION_ID, eventId.toString())
            : null;
        MDC.MDCCloseable tenant = tenantId != null
            ? MDC.putCloseable(TENANT_ID, tenantId.toString())
            : null;
        return () -> {
            if (tenant != null) {
                tenant.close();
            }
            if (correlation != null) {
                correlation.close();
            }
        };
    }
}

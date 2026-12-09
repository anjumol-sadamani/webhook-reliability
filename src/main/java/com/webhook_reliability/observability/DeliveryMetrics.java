package com.webhook_reliability.observability;

import com.webhook_reliability.delivery.DeliveryResult;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.function.Supplier;

/**
 * Micrometer metrics for the delivery pipeline. Exposed at /actuator/prometheus.
 *
 * <ul>
 *   <li>{@code webhook_deliveries_attempted_total} - every HTTP delivery attempt</li>
 *   <li>{@code webhook_deliveries_succeeded_total} - attempts the tenant accepted (2xx)</li>
 *   <li>{@code webhook_deliveries_failed_total} - failed attempts (a retried event counts once per failure)</li>
 *   <li>{@code webhook_retries_scheduled_total} - failed attempts that were scheduled for another try</li>
 *   <li>{@code webhook_retries_republished_total} - retries the RetryScheduler put back on Kafka</li>
 *   <li>{@code webhook_dead_letters_total{reason}} - rows written to dead_letters</li>
 *   <li>{@code webhook_delivery_latency_seconds{outcome}} - HTTP call latency, histogram</li>
 * </ul>
 *
 * Tags are deliberately low-cardinality: no tenant or event IDs.
 */
@Component
public class DeliveryMetrics {

    private static final List<String> DEAD_LETTER_REASONS = List.of(
        "DESERIALIZATION", "MAX_RETRIES_EXCEEDED", "TENANT_NOT_FOUND", "INFRASTRUCTURE_ERROR");

    private final MeterRegistry registry;
    private final Counter attempted;
    private final Counter succeeded;
    private final Counter failed;
    private final Counter retriesScheduled;
    private final Counter retriesRepublished;

    public DeliveryMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.attempted = Counter.builder("webhook.deliveries.attempted")
            .description("Webhook delivery attempts made").register(registry);
        this.succeeded = Counter.builder("webhook.deliveries.succeeded")
            .description("Webhook delivery attempts that succeeded").register(registry);
        this.failed = Counter.builder("webhook.deliveries.failed")
            .description("Webhook delivery attempts that failed").register(registry);
        this.retriesScheduled = Counter.builder("webhook.retries.scheduled")
            .description("Failed deliveries scheduled for retry").register(registry);
        this.retriesRepublished = Counter.builder("webhook.retries.republished")
            .description("Due retries re-published to Kafka by the retry scheduler").register(registry);
        // Pre-register so the series exist (at 0) before the first dead letter.
        DEAD_LETTER_REASONS.forEach(this::deadLetterCounter);
    }

    /** Runs one delivery attempt, counting it and recording its latency. Result is passed through untouched. */
    public DeliveryResult recordAttempt(Supplier<DeliveryResult> attempt) {
        attempted.increment();
        long start = System.nanoTime();
        try {
            DeliveryResult result = attempt.get();
            latency(result.success() ? "success" : "failure").record(elapsed(start), java.util.concurrent.TimeUnit.NANOSECONDS);
            (result.success() ? succeeded : failed).increment();
            return result;
        } catch (RuntimeException e) {
            latency("error").record(elapsed(start), java.util.concurrent.TimeUnit.NANOSECONDS);
            failed.increment();
            throw e;
        }
    }

    public void retryScheduled() {
        retriesScheduled.increment();
    }

    public void retryRepublished() {
        retriesRepublished.increment();
    }

    public void deadLettered(String reason) {
        deadLetterCounter(reason).increment();
    }

    private Counter deadLetterCounter(String reason) {
        return Counter.builder("webhook.dead_letters")
            .description("Messages/deliveries written to dead_letters")
            .tag("reason", reason)
            .register(registry);
    }

    private Timer latency(String outcome) {
        return Timer.builder("webhook.delivery.latency")
            .description("Latency of the HTTP call to the tenant webhook endpoint")
            .tag("outcome", outcome)
            .publishPercentileHistogram()
            .register(registry);
    }

    private static long elapsed(long startNanos) {
        return System.nanoTime() - startNanos;
    }
}

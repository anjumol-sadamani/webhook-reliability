package com.webhook_reliability.delivery;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.webhook_reliability.common.entity.DeadLetter;
import com.webhook_reliability.common.entity.Delivery;
import com.webhook_reliability.common.entity.Tenant;
import com.webhook_reliability.common.repository.DeadLetterRepository;
import com.webhook_reliability.common.repository.DeliveryRepository;
import com.webhook_reliability.common.repository.TenantRepository;
import com.webhook_reliability.observability.CorrelationContext;
import com.webhook_reliability.observability.DeliveryMetrics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Optional;
import java.util.UUID;

/**
 * Kafka consumer that delivers webhooks to tenant endpoints.
 *
 * Consumes messages from the webhook-events topic, calls the tenant's
 * webhook URL, and updates the delivery status in the database.
 * Uses manual offset commit per ADR-0001.
 */
@Service
public class DeliveryWorker {

    private static final Logger log = LoggerFactory.getLogger(DeliveryWorker.class);

    private final ObjectMapper objectMapper;
    private final TenantRepository tenantRepository;
    private final DeliveryRepository deliveryRepository;
    private final DeadLetterRepository deadLetterRepository;
    private final WebhookClient webhookClient;
    private final TransactionTemplate transactionTemplate;
    private final DeliveryMetrics metrics;

    public DeliveryWorker(
            ObjectMapper objectMapper,
            TenantRepository tenantRepository,
            DeliveryRepository deliveryRepository,
            DeadLetterRepository deadLetterRepository,
            WebhookClient webhookClient,
            TransactionTemplate transactionTemplate,
            DeliveryMetrics metrics) {
        this.objectMapper = objectMapper;
        this.tenantRepository = tenantRepository;
        this.deliveryRepository = deliveryRepository;
        this.deadLetterRepository = deadLetterRepository;
        this.webhookClient = webhookClient;
        this.transactionTemplate = transactionTemplate;
        this.metrics = metrics;
    }

    @KafkaListener(topics = "${outbox.topic}", groupId = "${delivery.consumer-group}")
    public void handleMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        DeliveryMessage message;
        try {
            message = objectMapper.readValue(record.value(), DeliveryMessage.class);
        } catch (JsonProcessingException e) {
            // Record to dead_letters per ADR-0001 (commit only after DB write)
            DeadLetter deadLetter = DeadLetter.forDeserialization(
                record.topic(), record.partition(), record.offset(),
                record.value(), e.getMessage()
            );
            deadLetterRepository.save(deadLetter);
            metrics.deadLettered(deadLetter.reason());
            log.error("Dead-lettered unparseable message at {}:{}:{}",
                record.topic(), record.partition(), record.offset(), e);
            ack.acknowledge();
            return;
        }

        try (var ignored = CorrelationContext.open(message.eventId(), message.tenantId())) {
            processDelivery(message, record);
        } catch (Exception e) {
            log.error("Failed to process delivery for event {}: {}", message.eventId(), e.getMessage(), e);
            // Rethrow to let KafkaErrorHandler manage retry/dead-letter per ADR-0005:
            // - Transient errors (DB down): infinite retry with backoff
            // - Non-transient errors: retry then dead-letter
            throw e;
        }

        ack.acknowledge();
    }

    private void processDelivery(DeliveryMessage message, ConsumerRecord<String, String> record) {
        UUID eventId = message.eventId();
        UUID tenantId = message.tenantId();

        // Look up tenant to get webhook URL
        Optional<Tenant> tenantOpt = tenantRepository.findById(tenantId);
        if (tenantOpt.isEmpty()) {
            DeadLetter deadLetter = DeadLetter.forTenantNotFound(
                eventId, record.topic(), record.partition(), record.offset()
            );
            deadLetterRepository.save(deadLetter);
            metrics.deadLettered(deadLetter.reason());
            log.error("Tenant {} not found for event {}, dead-lettered", tenantId, eventId);
            return;
        }
        Tenant tenant = tenantOpt.get();

        // Find or create delivery record
        Delivery delivery = deliveryRepository.findByEventId(eventId)
            .orElseGet(() -> deliveryRepository.save(Delivery.create(eventId)));

        // Check if already delivered (duplicate message)
        if ("delivered".equals(delivery.status())) {
            log.debug("Event {} already delivered, skipping", eventId);
            return;
        }

        // Check if already failed (shouldn't happen via Kafka, but defensive)
        if ("failed".equals(delivery.status())) {
            log.warn("Event {} already failed, skipping", eventId);
            return;
        }

        // Attempt delivery
        DeliveryResult result = metrics.recordAttempt(() -> webhookClient.send(
            tenant.webhookUrl(),
            eventId,  // webhook-id header for tenant idempotency
            message.body()
        ));

        // Update delivery status based on result
        if (result.success()) {
            deliveryRepository.markDelivered(delivery.id(), result.statusCode());
            log.info("Successfully delivered event {} to {}", eventId, tenant.webhookUrl());
        } else {
            handleFailure(delivery, result);
        }
    }

    private void handleFailure(Delivery delivery, DeliveryResult result) {
        int nextAttempt = delivery.attemptCount() + 1;

        if (nextAttempt >= BackoffCalculator.MAX_ATTEMPTS) {
            // Atomically record to dead_letters and mark delivery as failed
            DeadLetter deadLetter = DeadLetter.forMaxRetries(
                delivery.eventId(), nextAttempt, result.statusCode(), result.error()
            );
            transactionTemplate.executeWithoutResult(status -> {
                deadLetterRepository.save(deadLetter);
                deliveryRepository.markFailed(delivery.id());
            });
            metrics.deadLettered(deadLetter.reason());
            log.warn("Event {} failed after {} attempts, see dead_letters", delivery.eventId(), nextAttempt);
        } else {
            var nextRetryAt = BackoffCalculator.nextRetryAt(nextAttempt);
            deliveryRepository.scheduleRetry(delivery.id(), nextRetryAt, result.statusCode(), result.error());
            metrics.retryScheduled();
            log.info("Event {} scheduled for retry {} at {}", delivery.eventId(), nextAttempt, nextRetryAt);
        }
    }
}
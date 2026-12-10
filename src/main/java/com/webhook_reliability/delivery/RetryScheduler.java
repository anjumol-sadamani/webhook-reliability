package com.webhook_reliability.delivery;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.webhook_reliability.common.entity.DeadLetter;
import com.webhook_reliability.common.entity.Delivery;
import com.webhook_reliability.common.entity.Event;
import com.webhook_reliability.common.repository.DeadLetterRepository;
import com.webhook_reliability.common.repository.DeliveryRepository;
import com.webhook_reliability.common.repository.EventRepository;
import com.webhook_reliability.observability.CorrelationContext;
import com.webhook_reliability.observability.DeliveryMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Optional;

/**
 * Scheduled job that re-publishes failed deliveries to Kafka for retry.
 *
 * Polls the deliveries table for entries where status='pending' and
 * next_retry_at has passed, then re-publishes them to Kafka for the
 * DeliveryWorker to attempt again.
 *
 * Each due delivery is claimed (next_retry_at pushed forward under
 * FOR UPDATE SKIP LOCKED) before publishing, so neither another instance nor the
 * next poll picks it up again while the DeliveryWorker has not reported an outcome.
 */
@Service
public class RetryScheduler {

    private static final Logger log = LoggerFactory.getLogger(RetryScheduler.class);

    private final DeliveryRepository deliveryRepository;
    private final DeadLetterRepository deadLetterRepository;
    private final EventRepository eventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final DeliveryMetrics metrics;

    @Value("${outbox.topic}")
    private String topic;

    @Value("${retry.batch-size}")
    private int batchSize;

    public RetryScheduler(
            DeliveryRepository deliveryRepository,
            DeadLetterRepository deadLetterRepository,
            EventRepository eventRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            DeliveryMetrics metrics) {
        this.deliveryRepository = deliveryRepository;
        this.deadLetterRepository = deadLetterRepository;
        this.eventRepository = eventRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.metrics = metrics;
    }

    @Scheduled(fixedDelayString = "${retry.poll-interval-ms}")
    public void retryFailedDeliveries() {
        List<Delivery> dueDeliveries = deliveryRepository.claimDue(batchSize);

        for (Delivery delivery : dueDeliveries) {
            try (var ignored = CorrelationContext.open(delivery.eventId(), null)) {
                republishDelivery(delivery);
            } catch (Exception e) {
                log.warn("Failed to republish delivery {} for event {}, will retry when its claim expires",
                    delivery.id(), delivery.eventId(), e);
            }
        }

        if (!dueDeliveries.isEmpty()) {
            log.info("Re-published {} deliveries for retry", dueDeliveries.size());
        }
    }

    private void republishDelivery(Delivery delivery) throws Exception {
        Optional<Event> eventOpt = eventRepository.findById(delivery.eventId());
        if (eventOpt.isEmpty()) {
            // Event was deleted - record to dead_letters and mark failed
            DeadLetter deadLetter = DeadLetter.forMaxRetries(
                delivery.eventId(), delivery.attemptCount(), null, "Event not found during retry"
            );
            deadLetterRepository.save(deadLetter);
            metrics.deadLettered(deadLetter.reason());
            deliveryRepository.markFailed(delivery.id());
            log.error("Event {} not found for delivery {}, marked as failed",
                delivery.eventId(), delivery.id());
            return;
        }

        Event event = eventOpt.get();
        String messageValue = serializeMessage(event);

        kafkaTemplate.send(topic, event.tenantId().toString(), messageValue)
            .get();  // Wait for ack
        metrics.retryRepublished();

        log.debug("Re-published event {} for retry attempt {}", event.id(), delivery.attemptCount() + 1);
    }

    private String serializeMessage(Event event) throws JsonProcessingException {
        DeliveryMessage message = new DeliveryMessage(
            event.id(),
            event.tenantId(),
            event.body()
        );
        return objectMapper.writeValueAsString(message);
    }
}

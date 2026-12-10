package com.webhook_reliability.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.webhook_reliability.common.entity.Event;
import com.webhook_reliability.common.repository.EventRepository;
import com.webhook_reliability.delivery.DeliveryMessage;
import com.webhook_reliability.observability.CorrelationContext;
import org.apache.kafka.common.errors.RetriableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final EventRepository eventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate transactionTemplate;

    @Value("${outbox.topic}")
    private String topic;

    @Value("${outbox.batch-size}")
    private int batchSize;

    @Value("${outbox.enabled:true}")
    private boolean enabled;

    @Value("${outbox.send-timeout-ms}")
    private long sendTimeoutMs;

    public OutboxPublisher(
            EventRepository eventRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            TransactionTemplate transactionTemplate) {
        this.eventRepository = eventRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.transactionTemplate = transactionTemplate;
    }

    @Scheduled(fixedDelayString = "${outbox.poll-interval-ms}")
    public void scheduledPublish() {
        if (!enabled) {
            return;
        }
        publishPendingEvents();
    }

    /**
     * Runs in one transaction so the FOR UPDATE SKIP LOCKED row locks are held until the events
     * are marked published; other instances skip them meanwhile. Programmatic rather than
     * @Transactional because scheduledPublish() calls this from within the same bean.
     */
    public void publishPendingEvents() {
        transactionTemplate.executeWithoutResult(status -> publishBatch());
    }

    private void publishBatch() {
        List<Event> events = eventRepository.findUnpublished(batchSize);
        int published = 0;

        for (Event event : events) {
            try (var ignored = CorrelationContext.open(event.id(), event.tenantId())) {
                try {
                    String messageValue = serializeMessage(event);
                    kafkaTemplate.send(topic, event.tenantId().toString(), messageValue)
                        .get(sendTimeoutMs, TimeUnit.MILLISECONDS);  // Wait for ack
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    log.warn("Failed to publish event {}, will retry on next poll", event.id(), e);
                    if (isTransient(e)) {
                        break;  // broker unavailable: don't hold the locks while every send times out
                    }
                    continue;   // specific to this event: don't let it block the ones behind it
                }
                // Outside the catch: a database error must abort the batch, not be skipped
                eventRepository.markPublished(event.id());
                published++;
                log.debug("Published event {} to topic {}", event.id(), topic);
            }
        }

        if (published > 0) {
            log.info("Published {} events to Kafka", published);
        }
    }

    private static boolean isTransient(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause()) {
            if (t instanceof TimeoutException || t instanceof RetriableException) {
                return true;
            }
        }
        return false;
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
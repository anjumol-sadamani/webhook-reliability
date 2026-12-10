package com.webhook_reliability;

import com.webhook_reliability.delivery.DeliveryMessage;
import com.webhook_reliability.delivery.DeliveryResult;
import com.webhook_reliability.delivery.DeliveryWorker;
import com.webhook_reliability.delivery.RetryScheduler;
import com.webhook_reliability.delivery.WebhookClient;
import com.webhook_reliability.outbox.OutboxPublisher;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Work must be claimed by exactly one publisher/scheduler run. Kafka and the webhook endpoint
 * are mocked so that a send can be held "in flight" deterministically.
 */
@TestPropertySource(properties = "spring.kafka.listener.auto-startup=false")
@DirtiesContext
class ClaimingTest extends AbstractIntegrationTest {

    @MockitoBean
    KafkaTemplate<String, String> kafkaTemplate;

    @MockitoBean
    WebhookClient webhookClient;

    @Autowired
    OutboxPublisher outboxPublisher;

    @Autowired
    RetryScheduler retryScheduler;

    @Autowired
    DeliveryWorker deliveryWorker;

    @Test
    void concurrentPublishersDoNotPublishTheSameEvent() throws Exception {
        UUID tenantId = createTenant();
        for (int i = 0; i < 3; i++) {
            insertEvent(tenantId);
        }

        runWhileFirstSendIsInFlight(outboxPublisher::publishPendingEvents);

        verify(kafkaTemplate, times(3)).send(anyString(), anyString(), anyString());
        assertThat(unpublishedCount()).isZero();
    }

    @Test
    void concurrentRetrySchedulersDoNotRepublishTheSameDelivery() throws Exception {
        insertDueDelivery(insertEvent(createTenant()));

        runWhileFirstSendIsInFlight(retryScheduler::retryFailedDeliveries);

        verify(kafkaTemplate, times(1)).send(anyString(), anyString(), anyString());
    }

    @Test
    void nextPollDoesNotRepublishADeliveryStillAwaitingTheWorker() throws Exception {
        UUID eventId = insertEvent(createTenant());
        insertDueDelivery(eventId);
        sendsSucceed();

        retryScheduler.retryFailedDeliveries();
        retryScheduler.retryFailedDeliveries();

        verify(kafkaTemplate, times(1)).send(anyString(), anyString(), anyString());
        assertThat(isDue(eventId)).isFalse();
    }

    @Test
    void schedulerDoesNotRepublishWhileTheFirstAttemptIsStillRunning() throws Exception {
        UUID tenantId = createTenant();
        UUID eventId = insertEvent(tenantId);
        sendsSucceed();
        when(webhookClient.send(anyString(), any(), anyString())).thenAnswer(call -> {
            retryScheduler.retryFailedDeliveries(); // scheduler polls while the HTTP call is in flight
            return DeliveryResult.success(200);
        });

        String message = objectMapper.writeValueAsString(new DeliveryMessage(eventId, tenantId, "{}"));
        deliveryWorker.handleMessage(
            new ConsumerRecord<>("webhook-events", 0, 0L, tenantId.toString(), message),
            mock(Acknowledgment.class));

        verify(kafkaTemplate, never()).send(anyString(), anyString(), anyString());
    }

    @Test
    void expiredClaimIsRepublished() throws Exception {
        UUID eventId = insertEvent(createTenant());
        insertDueDelivery(eventId);
        sendsSucceed();

        retryScheduler.retryFailedDeliveries();
        // no outcome ever arrives and the lease runs out
        jdbc.sql("UPDATE deliveries SET next_retry_at = now() - interval '1 second'").update();
        retryScheduler.retryFailedDeliveries();

        verify(kafkaTemplate, times(2)).send(anyString(), anyString(), anyString());
    }

    @Test
    void publisherStopsTheBatchWhenKafkaIsUnavailableButKeepsEarlierProgress() throws Exception {
        UUID tenantId = createTenant();
        for (int i = 0; i < 3; i++) {
            insertEvent(tenantId);
        }
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
            .thenReturn(CompletableFuture.completedFuture(null))
            .thenReturn(CompletableFuture.failedFuture(new TimeoutException("broker down")));

        outboxPublisher.publishPendingEvents();

        verify(kafkaTemplate, times(2)).send(anyString(), anyString(), anyString());
        assertThat(unpublishedCount()).isEqualTo(2);
    }

    @Test
    void oneRejectedEventDoesNotBlockTheOnesBehindIt() throws Exception {
        UUID tenantId = createTenant();
        for (int i = 0; i < 3; i++) {
            insertEvent(tenantId);
        }
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
            .thenReturn(CompletableFuture.failedFuture(new RecordTooLargeException("too big")))
            .thenReturn(CompletableFuture.completedFuture(null));

        outboxPublisher.publishPendingEvents();

        verify(kafkaTemplate, times(3)).send(anyString(), anyString(), anyString());
        assertThat(unpublishedCount()).isEqualTo(1);
    }

    // ---------- helpers ----------

    /** Holds the first Kafka send open and runs the same job a second time meanwhile. */
    private void runWhileFirstSendIsInFlight(Runnable job) throws Exception {
        CountDownLatch inFlight = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean first = new AtomicBoolean(true);
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenAnswer(call -> {
            if (first.getAndSet(false)) {
                inFlight.countDown();
                release.await(10, TimeUnit.SECONDS);
            }
            return CompletableFuture.completedFuture(null);
        });

        ExecutorService other = Executors.newSingleThreadExecutor();
        try {
            Future<?> firstRun = other.submit(job);
            assertThat(inFlight.await(10, TimeUnit.SECONDS)).isTrue();
            job.run();
            release.countDown();
            firstRun.get(10, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            other.shutdownNow();
        }
    }

    private void sendsSucceed() {
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
            .thenReturn(CompletableFuture.completedFuture(null));
    }

    private UUID insertEvent(UUID tenantId) {
        return jdbc.sql("""
            INSERT INTO events (tenant_id, idempotency_key, body)
            VALUES (:tenantId, :key, '{}'::jsonb)
            RETURNING id
            """)
            .param("tenantId", tenantId)
            .param("key", "key-" + UUID.randomUUID())
            .query(UUID.class)
            .single();
    }

    private void insertDueDelivery(UUID eventId) {
        jdbc.sql("INSERT INTO deliveries (event_id, next_retry_at) VALUES (:e, now() - interval '1 second')")
            .param("e", eventId)
            .update();
    }

    private boolean isDue(UUID eventId) {
        return jdbc.sql("SELECT next_retry_at <= now() FROM deliveries WHERE event_id = :e")
            .param("e", eventId)
            .query(Boolean.class)
            .single();
    }

    private int unpublishedCount() {
        return jdbc.sql("SELECT COUNT(*) FROM events WHERE published_at IS NULL")
            .query(Integer.class)
            .single();
    }
}

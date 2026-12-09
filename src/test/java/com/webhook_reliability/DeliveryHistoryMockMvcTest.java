package com.webhook_reliability;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * MockMvc + Testcontainers tests for the delivery-history review areas:
 * pagination, tenant isolation, retrying delivered events, and double-retry races.
 */
@AutoConfigureMockMvc
class DeliveryHistoryMockMvcTest extends AbstractIntegrationTest {

    @Autowired
    MockMvc mvc;

    // ---------- Pagination ----------

    @Test
    void defaultLimitIs50AndMaxLimitIsAccepted() throws Exception {
        UUID tenant = createTenant();
        for (int i = 0; i < 55; i++) {
            insertDelivery(insertEvent(tenant), "pending", 0);
        }

        mvc.perform(get("/api/v1/deliveries"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.length()").value(50));
        mvc.perform(get("/api/v1/deliveries?limit=500"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.length()").value(55));
    }

    @Test
    void listsAreOrderedNewestFirst() throws Exception {
        UUID tenant = createTenant();
        UUID older = insertEvent(tenant);
        insertDelivery(older, "pending", 0);
        UUID newer = insertEvent(tenant);
        insertDelivery(newer, "pending", 0);

        mvc.perform(get("/api/v1/deliveries?tenantId=" + tenant))
            .andExpect(jsonPath("$[0].eventId").value(newer.toString()))
            .andExpect(jsonPath("$[1].eventId").value(older.toString()));
    }

    /** GAP: there is no offset/cursor, so rows beyond `limit` are unreachable. Documents current behaviour. */
    @Test
    void offsetAndCursorParamsAreIgnored_noWayToReachPageTwo() throws Exception {
        UUID tenant = createTenant();
        for (int i = 0; i < 3; i++) {
            insertDelivery(insertEvent(tenant), "pending", 0);
        }

        String page1 = mvc.perform(get("/api/v1/deliveries?limit=2"))
            .andReturn().getResponse().getContentAsString();
        String page2 = mvc.perform(get("/api/v1/deliveries?limit=2&offset=2&page=1&cursor=x"))
            .andReturn().getResponse().getContentAsString();

        assertThat(page2).isEqualTo(page1);
    }

    @Test
    void deadLetterLimitIsValidatedAndApplied() throws Exception {
        UUID tenant = createTenant();
        for (int i = 0; i < 3; i++) {
            insertDeadLetter(insertEvent(tenant), "MAX_RETRIES_EXCEEDED");
        }

        mvc.perform(get("/api/v1/dead-letters?limit=2"))
            .andExpect(jsonPath("$.length()").value(2));
        mvc.perform(get("/api/v1/dead-letters?limit=0")).andExpect(status().isBadRequest());
        mvc.perform(get("/api/v1/dead-letters?limit=501")).andExpect(status().isBadRequest());
    }

    // ---------- Tenant isolation ----------

    @Test
    void tenantFilterNeverLeaksOtherTenantsDeliveriesOrDeadLetters() throws Exception {
        UUID a = createTenant();
        UUID b = createTenant();
        UUID eventA = insertEvent(a);
        UUID eventB = insertEvent(b);
        insertDelivery(eventA, "failed", 15);
        insertDelivery(eventB, "failed", 15);
        insertDeadLetter(eventA, "MAX_RETRIES_EXCEEDED");
        insertDeadLetter(eventB, "MAX_RETRIES_EXCEEDED");
        insertDeadLetter(null, "DESERIALIZATION");

        mvc.perform(get("/api/v1/deliveries?tenantId=" + a))
            .andExpect(jsonPath("$.length()").value(1))
            .andExpect(jsonPath("$[0].tenantId").value(a.toString()));
        // eventless (deserialization) dead letters belong to no tenant and must not appear in a tenant view
        mvc.perform(get("/api/v1/dead-letters?tenantId=" + a))
            .andExpect(jsonPath("$.length()").value(1))
            .andExpect(jsonPath("$[0].tenantId").value(a.toString()));
        // event of B queried under tenant A's scope yields nothing
        mvc.perform(get("/api/v1/deliveries?tenantId=" + a + "&eventId=" + eventB))
            .andExpect(jsonPath("$.length()").value(0));
    }

    /**
     * GAP (security): the API has no authentication and tenantId is an optional, caller-supplied filter.
     * Any caller can see every tenant's deliveries and raw dead-letter payloads by omitting it.
     * This test pins the current behaviour; flip the assertion when auth/tenant scoping is added.
     */
    @Test
    void unscopedRequestExposesAllTenants_noAuth() throws Exception {
        UUID a = createTenant();
        UUID b = createTenant();
        insertDelivery(insertEvent(a), "pending", 0);
        insertDelivery(insertEvent(b), "pending", 0);

        mvc.perform(get("/api/v1/deliveries"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.length()").value(2));
    }

    /** GAP (security): retry takes no tenant, so any caller who knows an eventId can retry another tenant's delivery. */
    @Test
    void retryIsNotTenantScoped_noAuth() throws Exception {
        UUID b = createTenant();
        UUID eventB = insertEvent(b);
        insertDelivery(eventB, "failed", 15);

        mvc.perform(post("/api/v1/deliveries/" + eventB + "/retry"))
            .andExpect(status().isAccepted());
    }

    // ---------- Retrying an already-delivered / non-failed event ----------

    @Test
    void retryDeliveredReturns409AndLeavesRowUntouched() throws Exception {
        UUID event = insertEvent(createTenant());
        insertDelivery(event, "delivered", 3);

        mvc.perform(post("/api/v1/deliveries/" + event + "/retry"))
            .andExpect(status().isConflict())
            .andExpect(jsonPath("$.status").value(409))
            .andExpect(jsonPath("$.message").value(org.hamcrest.Matchers.containsString("delivered")));

        assertThat(statusOf(event)).isEqualTo("delivered");
        assertThat(attemptsOf(event)).isEqualTo(3);
    }

    @Test
    void retryPendingReturns409() throws Exception {
        UUID event = insertEvent(createTenant());
        insertDelivery(event, "pending", 2);

        mvc.perform(post("/api/v1/deliveries/" + event + "/retry"))
            .andExpect(status().isConflict());
        assertThat(attemptsOf(event)).isEqualTo(2);
    }

    @Test
    void retryUnknownIs404AndMalformedIdIs400() throws Exception {
        mvc.perform(post("/api/v1/deliveries/" + UUID.randomUUID() + "/retry"))
            .andExpect(status().isNotFound());
        mvc.perform(post("/api/v1/deliveries/not-a-uuid/retry"))
            .andExpect(status().isBadRequest());
    }

    // ---------- Double-retry races ----------

    @Test
    void secondSequentialRetryIsRejected() throws Exception {
        UUID event = insertEvent(createTenant());
        insertDelivery(event, "failed", 15);

        mvc.perform(post("/api/v1/deliveries/" + event + "/retry")).andExpect(status().isAccepted());
        mvc.perform(post("/api/v1/deliveries/" + event + "/retry")).andExpect(status().isConflict());
        assertThat(statusOf(event)).isEqualTo("pending");
        assertThat(attemptsOf(event)).isZero();
    }

    @Test
    void concurrentRetriesYieldExactlyOneAccepted() throws Exception {
        UUID event = insertEvent(createTenant());
        insertDelivery(event, "failed", 15);

        int threads = 10;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        List<Future<Integer>> results = new ArrayList<>();
        try {
            for (int i = 0; i < threads; i++) {
                Callable<Integer> task = () -> {
                    ready.countDown();
                    go.await();
                    return mvc.perform(post("/api/v1/deliveries/" + event + "/retry"))
                        .andReturn().getResponse().getStatus();
                };
                results.add(pool.submit(task));
            }
            ready.await();
            go.countDown();

            int accepted = 0;
            int conflicts = 0;
            for (Future<Integer> f : results) {
                int code = f.get();
                if (code == 202) accepted++;
                else if (code == 409) conflicts++;
            }
            assertThat(accepted).as("exactly one retry wins").isEqualTo(1);
            assertThat(conflicts).as("all others rejected").isEqualTo(threads - 1);
        } finally {
            pool.shutdownNow();
        }
        assertThat(statusOf(event)).isEqualTo("pending");
        assertThat(attemptsOf(event)).isZero();
    }

    // ---------- helpers ----------

    private String statusOf(UUID eventId) {
        return jdbc.sql("SELECT status FROM deliveries WHERE event_id = :e").param("e", eventId)
            .query(String.class).single();
    }

    private int attemptsOf(UUID eventId) {
        return jdbc.sql("SELECT attempt_count FROM deliveries WHERE event_id = :e").param("e", eventId)
            .query(Integer.class).single();
    }

    private UUID insertEvent(UUID tenantId) {
        return jdbc.sql("""
            INSERT INTO events (tenant_id, idempotency_key, body)
            VALUES (:tenantId, :key, '{"test":"data"}'::jsonb)
            RETURNING id
            """)
            .param("tenantId", tenantId)
            .param("key", "key-" + UUID.randomUUID())
            .query(UUID.class)
            .single();
    }

    // next_retry_at in the future so the RetryScheduler never touches test rows
    private void insertDelivery(UUID eventId, String status, int attempts) {
        jdbc.sql("""
            INSERT INTO deliveries (event_id, status, attempt_count, next_retry_at)
            VALUES (:e, :s, :a, now() + interval '1 hour')
            """)
            .param("e", eventId).param("s", status).param("a", attempts).update();
    }

    private void insertDeadLetter(UUID eventId, String reason) {
        jdbc.sql("""
            INSERT INTO dead_letters (event_id, reason, last_error, attempt_count)
            VALUES (:e, :r, 'boom', 0)
            """)
            .param("e", eventId).param("r", reason).update();
    }
}

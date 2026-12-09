package com.webhook_reliability;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.nullValue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * MockMvc + Testcontainers tests for the delivery-history review areas:
 * keyset pagination, tenant isolation, raw-payload exposure, retrying delivered events,
 * and double-retry races. Every request authenticates with the tenant's X-API-Key.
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

        mvc.perform(as(tenant, get("/api/v1/deliveries")))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.items.length()").value(50));
        mvc.perform(as(tenant, get("/api/v1/deliveries?limit=500")))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.items.length()").value(55));
    }

    @Test
    void listsAreOrderedNewestFirst() throws Exception {
        UUID tenant = createTenant();
        UUID older = insertEvent(tenant);
        insertDelivery(older, "pending", 0);
        UUID newer = insertEvent(tenant);
        insertDelivery(newer, "pending", 0);

        mvc.perform(as(tenant, get("/api/v1/deliveries")))
            .andExpect(jsonPath("$.items[0].eventId").value(newer.toString()))
            .andExpect(jsonPath("$.items[1].eventId").value(older.toString()));
    }

    @Test
    void cursorWalksEveryDeliveryExactlyOnce_noGapsNoDuplicates() throws Exception {
        UUID tenant = createTenant();
        List<UUID> expectedNewestFirst = new ArrayList<>();
        for (int i = 0; i < 7; i++) {
            UUID event = insertEvent(tenant);
            insertDelivery(event, "pending", 0);
            expectedNewestFirst.add(0, event);
        }

        List<String> seen = new ArrayList<>();
        String cursor = null;
        int pages = 0;
        do {
            String uri = "/api/v1/deliveries?limit=3" + (cursor == null ? "" : "&cursor=" + cursor);
            JsonNode page = json(mvc.perform(as(tenant, get(uri))).andExpect(status().isOk()).andReturn());
            page.get("items").forEach(i -> seen.add(i.get("eventId").asText()));
            cursor = page.get("nextCursor").isNull() ? null : page.get("nextCursor").asText();
            pages++;
        } while (cursor != null);

        assertThat(pages).isEqualTo(3); // 3 + 3 + 1
        assertThat(seen).containsExactlyElementsOf(expectedNewestFirst.stream().map(UUID::toString).toList());
    }

    @Test
    void lastPageHasNullNextCursor_evenWhenExactlyFull() throws Exception {
        UUID tenant = createTenant();
        for (int i = 0; i < 2; i++) {
            insertDelivery(insertEvent(tenant), "pending", 0);
        }

        // exactly `limit` rows exist: no further page, so no cursor
        mvc.perform(as(tenant, get("/api/v1/deliveries?limit=2")))
            .andExpect(jsonPath("$.items.length()").value(2))
            .andExpect(jsonPath("$.nextCursor").value(nullValue()));
        // fewer rows than limit
        mvc.perform(as(tenant, get("/api/v1/deliveries?limit=10")))
            .andExpect(jsonPath("$.nextCursor").value(nullValue()));
    }

    @Test
    void rowsSharingTheSameCreatedAtArePagedByIdTiebreaker() throws Exception {
        UUID tenant = createTenant();
        Instant sameInstant = Instant.parse("2026-01-01T00:00:00.123456Z");
        for (int i = 0; i < 5; i++) {
            insertDeliveryAt(insertEvent(tenant), sameInstant);
        }

        List<String> seen = new ArrayList<>();
        String cursor = null;
        do {
            String uri = "/api/v1/deliveries?limit=2" + (cursor == null ? "" : "&cursor=" + cursor);
            JsonNode page = json(mvc.perform(as(tenant, get(uri))).andReturn());
            page.get("items").forEach(i -> seen.add(i.get("deliveryId").asText()));
            cursor = page.get("nextCursor").isNull() ? null : page.get("nextCursor").asText();
        } while (cursor != null);

        assertThat(seen).hasSize(5).doesNotHaveDuplicates();
        assertThat(seen).isSortedAccordingTo(java.util.Comparator.reverseOrder());
    }

    @Test
    void cursorKeepsFiltersAndIgnoresRowsInsertedAfterFirstPage() throws Exception {
        UUID tenant = createTenant();
        UUID other = createTenant();
        for (int i = 0; i < 3; i++) {
            insertDelivery(insertEvent(tenant), "failed", 15);
        }
        insertDelivery(insertEvent(other), "failed", 15);

        JsonNode page1 = json(mvc.perform(as(tenant, get("/api/v1/deliveries?status=failed&limit=2"))).andReturn());
        String cursor = page1.get("nextCursor").asText();

        // a newer row arrives between page requests: offset paging would shift and repeat a row; keyset must not
        UUID newest = insertEvent(tenant);
        insertDelivery(newest, "failed", 15);

        JsonNode page2 = json(mvc.perform(as(tenant,
            get("/api/v1/deliveries?status=failed&limit=2&cursor=" + cursor))).andReturn());
        assertThat(page2.get("items")).hasSize(1);
        assertThat(page2.get("nextCursor").isNull()).isTrue();
        assertThat(page2.get("items").get(0).get("eventId").asText()).isNotEqualTo(newest.toString());
        assertThat(page2.get("items").get(0).get("tenantId").asText()).isEqualTo(tenant.toString());
    }

    @Test
    void deadLettersPaginate() throws Exception {
        UUID tenant = createTenant();
        insertDeadLetter(insertEvent(tenant), "MAX_RETRIES_EXCEEDED");
        insertDeadLetter(insertEvent(tenant), "MAX_RETRIES_EXCEEDED");
        insertDeadLetter(insertEvent(tenant), "TENANT_NOT_FOUND");

        List<String> seen = new ArrayList<>();
        String cursor = null;
        do {
            String uri = "/api/v1/dead-letters?limit=2" + (cursor == null ? "" : "&cursor=" + cursor);
            JsonNode page = json(mvc.perform(as(tenant, get(uri))).andExpect(status().isOk()).andReturn());
            page.get("items").forEach(i -> seen.add(i.get("id").asText()));
            cursor = page.get("nextCursor").isNull() ? null : page.get("nextCursor").asText();
        } while (cursor != null);

        assertThat(seen).hasSize(3).doesNotHaveDuplicates();
    }

    @Test
    void malformedCursorIsRejectedWith400() throws Exception {
        UUID tenant = createTenant();
        mvc.perform(as(tenant, get("/api/v1/deliveries?cursor=not-a-cursor"))).andExpect(status().isBadRequest());
        mvc.perform(as(tenant, get("/api/v1/dead-letters?cursor=!!!"))).andExpect(status().isBadRequest());
        String noSeparator = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString("garbage".getBytes());
        mvc.perform(as(tenant, get("/api/v1/deliveries?cursor=" + noSeparator)))
            .andExpect(status().isBadRequest())
            .andExpect(jsonPath("$.message").value("Invalid cursor"));
    }

    @Test
    void deadLetterLimitIsValidatedAndApplied() throws Exception {
        UUID tenant = createTenant();
        for (int i = 0; i < 3; i++) {
            insertDeadLetter(insertEvent(tenant), "MAX_RETRIES_EXCEEDED");
        }

        mvc.perform(as(tenant, get("/api/v1/dead-letters?limit=2")))
            .andExpect(jsonPath("$.items.length()").value(2));
        mvc.perform(as(tenant, get("/api/v1/dead-letters?limit=0"))).andExpect(status().isBadRequest());
        mvc.perform(as(tenant, get("/api/v1/dead-letters?limit=501"))).andExpect(status().isBadRequest());
    }

    // ---------- Tenant isolation ----------

    @Test
    void eachTenantOnlySeesItsOwnDeliveriesAndDeadLetters() throws Exception {
        UUID a = createTenant();
        UUID b = createTenant();
        UUID eventA = insertEvent(a);
        UUID eventB = insertEvent(b);
        insertDelivery(eventA, "failed", 15);
        insertDelivery(eventB, "failed", 15);
        insertDeadLetter(eventA, "MAX_RETRIES_EXCEEDED");
        insertDeadLetter(eventB, "MAX_RETRIES_EXCEEDED");
        insertDeadLetter(null, "DESERIALIZATION");

        mvc.perform(as(a, get("/api/v1/deliveries")))
            .andExpect(jsonPath("$.items.length()").value(1))
            .andExpect(jsonPath("$.items[0].tenantId").value(a.toString()));
        // eventless (deserialization) dead letters belong to no tenant and never appear
        mvc.perform(as(a, get("/api/v1/dead-letters")))
            .andExpect(jsonPath("$.items.length()").value(1))
            .andExpect(jsonPath("$.items[0].tenantId").value(a.toString()));
        // B's event looked up with A's key yields nothing
        mvc.perform(as(a, get("/api/v1/deliveries?eventId=" + eventB)))
            .andExpect(jsonPath("$.items.length()").value(0));
    }

    @Test
    void tenantIdQueryParamCannotOverrideTheApiKeysTenant() throws Exception {
        UUID a = createTenant();
        UUID b = createTenant();
        insertDelivery(insertEvent(a), "pending", 0);
        insertDelivery(insertEvent(b), "pending", 0);
        insertDeadLetter(insertEvent(b), "MAX_RETRIES_EXCEEDED");

        // A asks for B's data by naming B: the parameter is ignored, A's key decides
        mvc.perform(as(a, get("/api/v1/deliveries?tenantId=" + b)))
            .andExpect(jsonPath("$.items.length()").value(1))
            .andExpect(jsonPath("$.items[0].tenantId").value(a.toString()));
        mvc.perform(as(a, get("/api/v1/dead-letters?tenantId=" + b)))
            .andExpect(jsonPath("$.items.length()").value(0));
    }

    @Test
    void requestsWithoutOrWithUnknownApiKeyAreRejectedWith401() throws Exception {
        createTenant();

        mvc.perform(get("/api/v1/deliveries"))
            .andExpect(status().isUnauthorized())
            .andExpect(jsonPath("$.status").value(401));
        mvc.perform(get("/api/v1/dead-letters")).andExpect(status().isUnauthorized());
        mvc.perform(get("/api/v1/deliveries").header("X-API-Key", "whk_wrong"))
            .andExpect(status().isUnauthorized());
        mvc.perform(post("/api/v1/deliveries/" + UUID.randomUUID() + "/retry"))
            .andExpect(status().isUnauthorized());
    }

    /** Was a pinned security gap (retry took no tenant). Another tenant's delivery is now invisible: 404, untouched. */
    @Test
    void retryOfAnotherTenantsDeliveryReturns404AndLeavesItUntouched() throws Exception {
        UUID a = createTenant();
        UUID b = createTenant();
        UUID eventB = insertEvent(b);
        insertDelivery(eventB, "failed", 15);

        mvc.perform(as(a, post("/api/v1/deliveries/" + eventB + "/retry")))
            .andExpect(status().isNotFound());

        assertThat(statusOf(eventB)).isEqualTo("failed");
        assertThat(attemptsOf(eventB)).isEqualTo(15);

        // the owner can still retry it
        mvc.perform(as(b, post("/api/v1/deliveries/" + eventB + "/retry")))
            .andExpect(status().isAccepted());
    }

    // ---------- Raw payload exposure ----------

    @Test
    void listResponsesNeverContainRawPayload_detailEndpointDoes() throws Exception {
        UUID tenant = createTenant();
        UUID deadLetter = insertDeadLetterWithPayload(insertEvent(tenant), "{\"secret\":\"card-4111\"}");

        MvcResult list = mvc.perform(as(tenant, get("/api/v1/dead-letters"))).andExpect(status().isOk()).andReturn();
        String listBody = list.getResponse().getContentAsString();
        assertThat(listBody).doesNotContain("rawPayload").doesNotContain("card-4111").doesNotContain("raw_payload");
        mvc.perform(as(tenant, get("/api/v1/dead-letters")))
            .andExpect(jsonPath("$.items[0].id").value(deadLetter.toString()));

        mvc.perform(as(tenant, get("/api/v1/dead-letters/" + deadLetter)))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.id").value(deadLetter.toString()))
            .andExpect(jsonPath("$.tenantId").value(tenant.toString()))
            .andExpect(jsonPath("$.rawPayload").value("{\"secret\":\"card-4111\"}"));

        // deliveries never carried payloads either
        insertDelivery(insertEvent(tenant), "pending", 0);
        String deliveries = mvc.perform(as(tenant, get("/api/v1/deliveries"))).andReturn().getResponse().getContentAsString();
        assertThat(deliveries).doesNotContain("rawPayload").doesNotContain("card-4111");
    }

    @Test
    void deadLetterDetailIsTenantScoped() throws Exception {
        UUID a = createTenant();
        UUID b = createTenant();
        UUID deadLetterB = insertDeadLetterWithPayload(insertEvent(b), "{\"x\":1}");
        UUID eventless = insertDeadLetterWithPayload(null, "garbage");

        mvc.perform(as(a, get("/api/v1/dead-letters/" + deadLetterB))).andExpect(status().isNotFound());
        mvc.perform(as(a, get("/api/v1/dead-letters/" + eventless))).andExpect(status().isNotFound());
        mvc.perform(as(a, get("/api/v1/dead-letters/" + UUID.randomUUID()))).andExpect(status().isNotFound());
        mvc.perform(as(a, get("/api/v1/dead-letters/not-a-uuid"))).andExpect(status().isBadRequest());
        mvc.perform(get("/api/v1/dead-letters/" + deadLetterB)).andExpect(status().isUnauthorized());
    }

    // ---------- Retrying an already-delivered / non-failed event ----------

    @Test
    void retryDeliveredReturns409AndLeavesRowUntouched() throws Exception {
        UUID tenant = createTenant();
        UUID event = insertEvent(tenant);
        insertDelivery(event, "delivered", 3);

        mvc.perform(as(tenant, post("/api/v1/deliveries/" + event + "/retry")))
            .andExpect(status().isConflict())
            .andExpect(jsonPath("$.status").value(409))
            .andExpect(jsonPath("$.message").value(org.hamcrest.Matchers.containsString("delivered")));

        assertThat(statusOf(event)).isEqualTo("delivered");
        assertThat(attemptsOf(event)).isEqualTo(3);
    }

    @Test
    void retryPendingReturns409() throws Exception {
        UUID tenant = createTenant();
        UUID event = insertEvent(tenant);
        insertDelivery(event, "pending", 2);

        mvc.perform(as(tenant, post("/api/v1/deliveries/" + event + "/retry")))
            .andExpect(status().isConflict());
        assertThat(attemptsOf(event)).isEqualTo(2);
    }

    @Test
    void retryUnknownIs404AndMalformedIdIs400() throws Exception {
        UUID tenant = createTenant();
        mvc.perform(as(tenant, post("/api/v1/deliveries/" + UUID.randomUUID() + "/retry")))
            .andExpect(status().isNotFound());
        mvc.perform(as(tenant, post("/api/v1/deliveries/not-a-uuid/retry")))
            .andExpect(status().isBadRequest());
    }

    // ---------- Double-retry races ----------

    @Test
    void secondSequentialRetryIsRejected() throws Exception {
        UUID tenant = createTenant();
        UUID event = insertEvent(tenant);
        insertDelivery(event, "failed", 15);

        mvc.perform(as(tenant, post("/api/v1/deliveries/" + event + "/retry"))).andExpect(status().isAccepted());
        mvc.perform(as(tenant, post("/api/v1/deliveries/" + event + "/retry"))).andExpect(status().isConflict());
        assertThat(statusOf(event)).isEqualTo("pending");
        assertThat(attemptsOf(event)).isZero();
    }

    @Test
    void concurrentRetriesYieldExactlyOneAccepted() throws Exception {
        UUID tenant = createTenant();
        UUID event = insertEvent(tenant);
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
                    return mvc.perform(as(tenant, post("/api/v1/deliveries/" + event + "/retry")))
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

    private MockHttpServletRequestBuilder as(UUID tenantId, MockHttpServletRequestBuilder request) {
        return request.header("X-API-Key", apiKeyOf(tenantId));
    }

    private JsonNode json(MvcResult result) throws Exception {
        return objectMapper.readTree(result.getResponse().getContentAsString());
    }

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

    private void insertDeliveryAt(UUID eventId, Instant createdAt) {
        jdbc.sql("""
            INSERT INTO deliveries (event_id, status, attempt_count, next_retry_at, created_at)
            VALUES (:e, 'pending', 0, now() + interval '1 hour', :c)
            """)
            .param("e", eventId).param("c", java.sql.Timestamp.from(createdAt)).update();
    }

    private void insertDeadLetter(UUID eventId, String reason) {
        jdbc.sql("""
            INSERT INTO dead_letters (event_id, reason, last_error, attempt_count)
            VALUES (:e, :r, 'boom', 0)
            """)
            .param("e", eventId).param("r", reason).update();
    }

    private UUID insertDeadLetterWithPayload(UUID eventId, String rawPayload) {
        return jdbc.sql("""
            INSERT INTO dead_letters (event_id, reason, raw_payload, last_error, attempt_count)
            VALUES (:e, 'MAX_RETRIES_EXCEEDED', :p, 'boom', 0)
            RETURNING id
            """)
            .param("e", eventId).param("p", rawPayload).query(UUID.class).single();
    }
}

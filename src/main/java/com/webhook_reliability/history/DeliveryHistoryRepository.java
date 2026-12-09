package com.webhook_reliability.history;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Read/query access for delivery history and dead letters.
 * Every query is scoped to a tenant (taken from the authenticated API key, never from the
 * client); other filters are optional and only non-null ones are added to the WHERE clause.
 * Lists are ordered by (created_at DESC, id DESC); pass the previous page's last
 * row as `after` for keyset pagination. Callers fetch limit+1 rows to detect a next page.
 */
@Repository
public class DeliveryHistoryRepository {

    private final JdbcClient jdbc;

    private static final RowMapper<DeliveryView> DELIVERY_MAPPER = (rs, rowNum) -> new DeliveryView(
        rs.getObject("id", UUID.class),
        rs.getObject("event_id", UUID.class),
        rs.getObject("tenant_id", UUID.class),
        rs.getString("status"),
        rs.getInt("attempt_count"),
        rs.getObject("last_status_code", Integer.class),
        rs.getString("last_error"),
        rs.getTimestamp("next_retry_at").toInstant(),
        rs.getTimestamp("created_at").toInstant(),
        rs.getTimestamp("updated_at").toInstant()
    );

    private static final RowMapper<DeadLetterView> DEAD_LETTER_MAPPER = (rs, rowNum) -> new DeadLetterView(
        rs.getObject("id", UUID.class),
        rs.getObject("event_id", UUID.class),
        rs.getObject("tenant_id", UUID.class),
        rs.getString("reason"),
        rs.getString("topic"),
        rs.getObject("partition_num", Integer.class),
        rs.getObject("offset_num", Long.class),
        rs.getObject("last_status_code", Integer.class),
        rs.getString("last_error"),
        rs.getInt("attempt_count"),
        rs.getTimestamp("created_at").toInstant()
    );

    private static final RowMapper<DeadLetterDetailView> DEAD_LETTER_DETAIL_MAPPER = (rs, rowNum) -> new DeadLetterDetailView(
        rs.getObject("id", UUID.class),
        rs.getObject("event_id", UUID.class),
        rs.getObject("tenant_id", UUID.class),
        rs.getString("reason"),
        rs.getString("topic"),
        rs.getObject("partition_num", Integer.class),
        rs.getObject("offset_num", Long.class),
        rs.getString("raw_payload"),
        rs.getObject("last_status_code", Integer.class),
        rs.getString("last_error"),
        rs.getInt("attempt_count"),
        rs.getTimestamp("created_at").toInstant()
    );

    private static final String DELIVERY_SELECT = """
        SELECT d.id, d.event_id, e.tenant_id, d.status, d.attempt_count,
               d.last_status_code, d.last_error, d.next_retry_at, d.created_at, d.updated_at
        FROM deliveries d
        JOIN events e ON e.id = d.event_id
        """;

    public DeliveryHistoryRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public List<DeliveryView> findDeliveries(UUID tenantId, UUID eventId, String status, Cursor after, int limit) {
        // tenant scope is mandatory and always applied
        List<String> conditions = new ArrayList<>(List.of("e.tenant_id = :tenantId"));
        Map<String, Object> params = new HashMap<>();
        params.put("tenantId", tenantId);
        if (eventId != null) {
            conditions.add("d.event_id = :eventId");
            params.put("eventId", eventId);
        }
        if (status != null) {
            conditions.add("d.status = :status");
            params.put("status", status);
        }
        if (after != null) {
            conditions.add("(d.created_at, d.id) < (:afterCreatedAt, :afterId)");
            params.put("afterCreatedAt", Timestamp.from(after.createdAt()));
            params.put("afterId", after.id());
        }
        params.put("limit", limit);

        String sql = DELIVERY_SELECT + where(conditions) + """
             ORDER BY d.created_at DESC, d.id DESC
             LIMIT :limit
            """;

        return jdbc.sql(sql)
            .params(params)
            .query(DELIVERY_MAPPER)
            .list();
    }

    public Optional<DeliveryView> findDeliveryByEventId(UUID tenantId, UUID eventId) {
        return jdbc.sql(DELIVERY_SELECT + " WHERE d.event_id = :eventId AND e.tenant_id = :tenantId")
            .param("eventId", eventId)
            .param("tenantId", tenantId)
            .query(DELIVERY_MAPPER)
            .optional();
    }

    public List<DeadLetterView> findDeadLetters(UUID tenantId, String reason, Cursor after, int limit) {
        // Inner join + mandatory tenant scope: eventless dead letters (e.g. deserialization
        // failures) belong to no tenant and are never listed.
        List<String> conditions = new ArrayList<>(List.of("e.tenant_id = :tenantId"));
        Map<String, Object> params = new HashMap<>();
        params.put("tenantId", tenantId);
        if (reason != null) {
            conditions.add("dl.reason = :reason");
            params.put("reason", reason);
        }
        if (after != null) {
            conditions.add("(dl.created_at, dl.id) < (:afterCreatedAt, :afterId)");
            params.put("afterCreatedAt", Timestamp.from(after.createdAt()));
            params.put("afterId", after.id());
        }
        params.put("limit", limit);

        // raw_payload is deliberately not selected: it is only served by the detail endpoint
        String sql = """
            SELECT dl.id, dl.event_id, e.tenant_id, dl.reason, dl.topic, dl.partition_num,
                   dl.offset_num, dl.last_status_code, dl.last_error, dl.attempt_count, dl.created_at
            FROM dead_letters dl
            JOIN events e ON e.id = dl.event_id
            """ + where(conditions) + """
             ORDER BY dl.created_at DESC, dl.id DESC
             LIMIT :limit
            """;

        return jdbc.sql(sql)
            .params(params)
            .query(DEAD_LETTER_MAPPER)
            .list();
    }

    public Optional<DeadLetterDetailView> findDeadLetterById(UUID tenantId, UUID id) {
        return jdbc.sql("""
            SELECT dl.*, e.tenant_id
            FROM dead_letters dl
            JOIN events e ON e.id = dl.event_id
            WHERE dl.id = :id AND e.tenant_id = :tenantId
            """)
            .param("id", id)
            .param("tenantId", tenantId)
            .query(DEAD_LETTER_DETAIL_MAPPER)
            .optional();
    }

    /**
     * Atomically moves a failed delivery back to pending with a fresh retry budget,
     * due immediately so the RetryScheduler picks it up on its next poll.
     * Returns false if the tenant has no such delivery or it is not in 'failed' status.
     */
    public boolean resetFailedForRetry(UUID tenantId, UUID eventId) {
        int updated = jdbc.sql("""
            UPDATE deliveries d
            SET status = 'pending',
                attempt_count = 0,
                next_retry_at = now(),
                updated_at = now()
            FROM events e
            WHERE e.id = d.event_id
              AND d.event_id = :eventId
              AND e.tenant_id = :tenantId
              AND d.status = 'failed'
            """)
            .param("eventId", eventId)
            .param("tenantId", tenantId)
            .update();
        return updated == 1;
    }

    private static String where(List<String> conditions) {
        return conditions.isEmpty() ? "" : " WHERE " + String.join(" AND ", conditions);
    }
}

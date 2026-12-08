package com.webhook_reliability.history;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Read/query access for delivery history and dead letters.
 * Filters are optional; only non-null filters are added to the WHERE clause.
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

    public List<DeliveryView> findDeliveries(UUID eventId, UUID tenantId, String status, int limit) {
        List<String> conditions = new ArrayList<>();
        Map<String, Object> params = new HashMap<>();
        if (eventId != null) {
            conditions.add("d.event_id = :eventId");
            params.put("eventId", eventId);
        }
        if (tenantId != null) {
            conditions.add("e.tenant_id = :tenantId");
            params.put("tenantId", tenantId);
        }
        if (status != null) {
            conditions.add("d.status = :status");
            params.put("status", status);
        }
        params.put("limit", limit);

        String sql = DELIVERY_SELECT + where(conditions) + """
             ORDER BY d.created_at DESC
             LIMIT :limit
            """;

        return jdbc.sql(sql)
            .params(params)
            .query(DELIVERY_MAPPER)
            .list();
    }

    public Optional<DeliveryView> findDeliveryByEventId(UUID eventId) {
        return jdbc.sql(DELIVERY_SELECT + " WHERE d.event_id = :eventId")
            .param("eventId", eventId)
            .query(DELIVERY_MAPPER)
            .optional();
    }

    public List<DeadLetterView> findDeadLetters(UUID tenantId, String reason, int limit) {
        List<String> conditions = new ArrayList<>();
        Map<String, Object> params = new HashMap<>();
        if (tenantId != null) {
            conditions.add("e.tenant_id = :tenantId");
            params.put("tenantId", tenantId);
        }
        if (reason != null) {
            conditions.add("dl.reason = :reason");
            params.put("reason", reason);
        }
        params.put("limit", limit);

        // LEFT JOIN: deserialization dead letters have no event
        String sql = """
            SELECT dl.*, e.tenant_id
            FROM dead_letters dl
            LEFT JOIN events e ON e.id = dl.event_id
            """ + where(conditions) + """
             ORDER BY dl.created_at DESC
             LIMIT :limit
            """;

        return jdbc.sql(sql)
            .params(params)
            .query(DEAD_LETTER_MAPPER)
            .list();
    }

    /**
     * Atomically moves a failed delivery back to pending with a fresh retry budget,
     * due immediately so the RetryScheduler picks it up on its next poll.
     * Returns false if no delivery exists for the event or it is not in 'failed' status.
     */
    public boolean resetFailedForRetry(UUID eventId) {
        int updated = jdbc.sql("""
            UPDATE deliveries
            SET status = 'pending',
                attempt_count = 0,
                next_retry_at = now(),
                updated_at = now()
            WHERE event_id = :eventId AND status = 'failed'
            """)
            .param("eventId", eventId)
            .update();
        return updated == 1;
    }

    private static String where(List<String> conditions) {
        return conditions.isEmpty() ? "" : " WHERE " + String.join(" AND ", conditions);
    }
}

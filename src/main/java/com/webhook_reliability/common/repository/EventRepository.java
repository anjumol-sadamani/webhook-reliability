package com.webhook_reliability.common.repository;

import com.webhook_reliability.common.entity.Event;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class EventRepository {

    private final JdbcClient jdbc;

    private static final RowMapper<Event> ROW_MAPPER = (rs, rowNum) -> {
        Timestamp publishedAt = rs.getTimestamp("published_at");
        return new Event(
            rs.getObject("id", UUID.class),
            rs.getObject("tenant_id", UUID.class),
            rs.getString("idempotency_key"),
            rs.getString("body"),
            publishedAt != null ? publishedAt.toInstant() : null,
            rs.getTimestamp("created_at").toInstant()
        );
    };

    public EventRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Idempotent save: inserts the event or returns the existing one if duplicate.
     * Uses ON CONFLICT DO NOTHING to handle concurrent duplicate requests gracefully.
     */
    public Event save(Event event) {
        jdbc.sql("""
            INSERT INTO events (tenant_id, idempotency_key, body)
            VALUES (:tenantId, :idempotencyKey, :body::jsonb)
            ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
            """)
            .param("tenantId", event.tenantId())
            .param("idempotencyKey", event.idempotencyKey())
            .param("body", event.body())
            .update();

        // Return the row (either newly inserted or existing)
        return findByTenantIdAndIdempotencyKey(event.tenantId(), event.idempotencyKey())
            .orElseThrow(() -> new IllegalStateException("Event should exist after insert"));
    }

    public Optional<Event> findById(UUID id) {
        return jdbc.sql("SELECT * FROM events WHERE id = :id")
            .param("id", id)
            .query(ROW_MAPPER)
            .optional();
    }

    public Optional<Event> findByTenantIdAndIdempotencyKey(UUID tenantId, String idempotencyKey) {
        return jdbc.sql("SELECT * FROM events WHERE tenant_id = :tenantId AND idempotency_key = :idempotencyKey")
            .param("tenantId", tenantId)
            .param("idempotencyKey", idempotencyKey)
            .query(ROW_MAPPER)
            .optional();
    }

    public List<Event> findUnpublished(int limit) {
        return jdbc.sql("""
            SELECT * FROM events
            WHERE published_at IS NULL
            ORDER BY created_at
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """)
            .param("limit", limit)
            .query(ROW_MAPPER)
            .list();
    }

    public void markPublished(UUID id) {
        jdbc.sql("UPDATE events SET published_at = now() WHERE id = :id")
            .param("id", id)
            .update();
    }
}
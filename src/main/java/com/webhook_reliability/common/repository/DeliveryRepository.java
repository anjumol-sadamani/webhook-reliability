package com.webhook_reliability.common.repository;

import com.webhook_reliability.common.entity.Delivery;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class DeliveryRepository {

    private final JdbcClient jdbc;

    private static final RowMapper<Delivery> ROW_MAPPER = (rs, rowNum) -> new Delivery(
        rs.getObject("id", UUID.class),
        rs.getObject("event_id", UUID.class),
        rs.getTimestamp("next_retry_at").toInstant(),
        rs.getInt("attempt_count"),
        rs.getString("status"),
        rs.getObject("last_status_code", Integer.class),
        rs.getString("last_error"),
        rs.getTimestamp("created_at").toInstant(),
        rs.getTimestamp("updated_at").toInstant()
    );

    /** How long a delivery stays hidden from the RetryScheduler once someone is working on it. */
    private final long claimLeaseMs;

    public DeliveryRepository(JdbcClient jdbc, @Value("${retry.claim-lease-ms}") long claimLeaseMs) {
        this.jdbc = jdbc;
        this.claimLeaseMs = claimLeaseMs;
    }

    public Delivery save(Delivery delivery) {
        return jdbc.sql("""
            INSERT INTO deliveries (event_id, next_retry_at)
            VALUES (:eventId, now() + :leaseMs * interval '1 millisecond')
            RETURNING *
            """)
            .param("eventId", delivery.eventId())
            .param("leaseMs", claimLeaseMs)
            .query(ROW_MAPPER)
            .single();
    }

    public Optional<Delivery> findByEventId(UUID eventId) {
        return jdbc.sql("SELECT * FROM deliveries WHERE event_id = :eventId")
            .param("eventId", eventId)
            .query(ROW_MAPPER)
            .optional();
    }

    public Optional<Delivery> findByEventIdAndTenantId(UUID eventId, UUID tenantId) {
        return jdbc.sql("""
            SELECT d.* FROM deliveries d
            JOIN events e ON e.id = d.event_id
            WHERE d.event_id = :eventId AND e.tenant_id = :tenantId
            """)
            .param("eventId", eventId)
            .param("tenantId", tenantId)
            .query(ROW_MAPPER)
            .optional();
    }

    /**
     * Claims due deliveries by pushing next_retry_at forward by the lease, in one atomic statement.
     * Concurrent schedulers skip each other's locked rows, and later polls do not see claimed rows.
     * The DeliveryWorker's outcome overwrites next_retry_at; if no outcome arrives (publish failed,
     * message lost) the delivery becomes due again when the lease expires.
     */
    public List<Delivery> claimDue(int limit) {
        return jdbc.sql("""
            UPDATE deliveries
            SET next_retry_at = now() + :leaseMs * interval '1 millisecond',
                updated_at = now()
            WHERE id IN (
                SELECT id FROM deliveries
                WHERE status = 'pending' AND next_retry_at <= now()
                ORDER BY next_retry_at
                LIMIT :limit
                FOR UPDATE SKIP LOCKED
            )
            RETURNING *
            """)
            .param("leaseMs", claimLeaseMs)
            .param("limit", limit)
            .query(ROW_MAPPER)
            .list();
    }

    public void markDelivered(UUID id, int statusCode) {
        jdbc.sql("""
            UPDATE deliveries
            SET status = 'delivered',
                last_status_code = :statusCode,
                last_error = NULL,
                updated_at = now()
            WHERE id = :id
            """)
            .param("id", id)
            .param("statusCode", statusCode)
            .update();
    }

    public void scheduleRetry(UUID id, Instant nextRetryAt, int statusCode, String error) {
        jdbc.sql("""
            UPDATE deliveries
            SET next_retry_at = :nextRetryAt,
                attempt_count = attempt_count + 1,
                last_status_code = :statusCode,
                last_error = :error,
                updated_at = now()
            WHERE id = :id
            """)
            .param("id", id)
            .param("nextRetryAt", Timestamp.from(nextRetryAt))
            .param("statusCode", statusCode)
            .param("error", error)
            .update();
    }

    public void markFailed(UUID id) {
        jdbc.sql("""
            UPDATE deliveries
            SET status = 'failed',
                updated_at = now()
            WHERE id = :id
            """)
            .param("id", id)
            .update();
    }
}
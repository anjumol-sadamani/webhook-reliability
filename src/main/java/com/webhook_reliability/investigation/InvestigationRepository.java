package com.webhook_reliability.investigation;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.UUID;

@Repository
public class InvestigationRepository {

    private final JdbcClient jdbc;

    private static final RowMapper<FailureContext> ROW_MAPPER = (rs, rowNum) -> {
        var createdAt = rs.getTimestamp("created_at");
        return new FailureContext(
            rs.getObject("id", UUID.class),
            rs.getString("reason"),
            rs.getObject("last_status_code", Integer.class),
            rs.getString("last_error"),
            rs.getInt("attempt_count"),
            createdAt != null ? createdAt.toInstant() : null,
            rs.getString("tenant_name"),
            rs.getString("webhook_url")
        );
    };

    public InvestigationRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<FailureContext> findByIdAndTenantId(UUID deadLetterId, UUID tenantId) {
        return jdbc.sql("""
            SELECT
                dl.id,
                dl.reason,
                dl.last_status_code,
                dl.last_error,
                dl.attempt_count,
                dl.created_at,
                t.name AS tenant_name,
                t.webhook_url
            FROM dead_letters dl
            LEFT JOIN events e ON dl.event_id = e.id
            LEFT JOIN tenants t ON e.tenant_id = t.id
            WHERE dl.id = :id AND e.tenant_id = :tenantId
            """)
            .param("id", deadLetterId)
            .param("tenantId", tenantId)
            .query(ROW_MAPPER)
            .optional();
    }
}
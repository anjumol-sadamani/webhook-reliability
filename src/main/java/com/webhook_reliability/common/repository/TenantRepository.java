package com.webhook_reliability.common.repository;

import com.webhook_reliability.common.entity.IdempotencyKeyFrom;
import com.webhook_reliability.common.entity.Tenant;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.UUID;

@Repository
public class TenantRepository {

    private final JdbcClient jdbc;

    private static final RowMapper<Tenant> ROW_MAPPER = (rs, rowNum) -> new Tenant(
        rs.getObject("id", UUID.class),
        rs.getString("name"),
        IdempotencyKeyFrom.valueOf(rs.getString("idempotency_key_from")),
        rs.getString("idempotency_key_path"),
        rs.getString("webhook_url"),
        rs.getTimestamp("created_at").toInstant()
    );

    public TenantRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public Tenant save(Tenant tenant) {
        return jdbc.sql("""
            INSERT INTO tenants (name, idempotency_key_from, idempotency_key_path, webhook_url)
            VALUES (:name, :idempotencyKeyFrom, :idempotencyKeyPath, :webhookUrl)
            RETURNING *
            """)
            .param("name", tenant.name())
            .param("idempotencyKeyFrom", tenant.idempotencyKeyFrom().name())
            .param("idempotencyKeyPath", tenant.idempotencyKeyPath())
            .param("webhookUrl", tenant.webhookUrl())
            .query(ROW_MAPPER)
            .single();
    }

    public Optional<Tenant> findById(UUID id) {
        return jdbc.sql("SELECT * FROM tenants WHERE id = :id")
            .param("id", id)
            .query(ROW_MAPPER)
            .optional();
    }
}
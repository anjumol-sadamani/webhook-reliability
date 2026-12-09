package com.webhook_reliability.health;

import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * Verifies the database the ingestion API, outbox publisher, delivery worker and
 * retry scheduler all depend on can serve a query, and reports round-trip time.
 * Exposed as {@code components.database} in /actuator/health.
 */
@Component("database")
public class DatabaseHealthIndicator implements HealthIndicator {

    private final JdbcClient jdbc;

    public DatabaseHealthIndicator(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public Health health() {
        long start = System.nanoTime();
        try {
            // Touch a table the workers actually use, not just the connection.
            jdbc.sql("SELECT 1 FROM deliveries LIMIT 1").query().listOfRows();
            return Health.up()
                .withDetail("responseTimeMs", (System.nanoTime() - start) / 1_000_000)
                .build();
        } catch (Exception e) {
            return Health.down(e).build();
        }
    }
}

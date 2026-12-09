package com.webhook_reliability.health;

import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Verifies the Kafka cluster the outbox publisher, retry scheduler and delivery
 * worker depend on is reachable, and that the events topic's cluster has brokers.
 * Exposed as {@code components.kafka} in /actuator/health.
 *
 * Holds one lazily-created AdminClient rather than opening a connection per probe.
 */
@Component("kafka")
public class KafkaHealthIndicator implements HealthIndicator {

    private final KafkaAdmin kafkaAdmin;
    private final long timeoutMs;
    private volatile Admin admin;

    public KafkaHealthIndicator(
            KafkaAdmin kafkaAdmin,
            @Value("${management.health.kafka.timeout-ms:3000}") long timeoutMs) {
        this.kafkaAdmin = kafkaAdmin;
        this.timeoutMs = timeoutMs;
    }

    @Override
    public Health health() {
        try {
            DescribeClusterResult cluster = admin().describeCluster();
            String clusterId = cluster.clusterId().get(timeoutMs, TimeUnit.MILLISECONDS);
            int nodes = cluster.nodes().get(timeoutMs, TimeUnit.MILLISECONDS).size();
            if (nodes == 0) {
                return Health.down().withDetail("error", "no brokers available").build();
            }
            return Health.up()
                .withDetail("clusterId", clusterId)
                .withDetail("brokers", nodes)
                .build();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Health.down(e).build();
        } catch (Exception e) {
            return Health.down(e).build();
        }
    }

    private Admin admin() {
        Admin local = admin;
        if (local == null) {
            synchronized (this) {
                local = admin;
                if (local == null) {
                    Map<String, Object> props = new HashMap<>(kafkaAdmin.getConfigurationProperties());
                    props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) timeoutMs);
                    props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) timeoutMs);
                    local = Admin.create(props);
                    admin = local;
                }
            }
        }
        return local;
    }

    @PreDestroy
    void close() {
        Admin local = admin;
        if (local != null) {
            local.close();
        }
    }
}

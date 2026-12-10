# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build & Run Commands

```bash
# Start dependencies (PostgreSQL, Kafka)
docker-compose up -d

# Build
./mvnw compile

# Run application
./mvnw spring-boot:run

# Run all tests
./mvnw test

# Run a single test class
./mvnw test -Dtest=ClassName

# Run a single test method
./mvnw test -Dtest=ClassName#methodName
```

## Architecture Overview

Webhook reliability system delivering events from producers to tenant webhook endpoints with at-least-once delivery, idempotent ingestion, and exponential backoff retry.

### Event Flow

1. **Register Tenant** at `POST /api/v1/tenants/register` - configures webhook destination
2. **Ingestion API** receives events at `POST /api/v1/events/{tenantId}`
3. Extracts idempotency key from body (JSONPath) or header based on tenant config
4. Deduplicates by `(tenant_id, idempotency_key)` unique constraint
5. Stores event in PostgreSQL with `published_at = NULL`
6. **Outbox Publisher** polls unpublished events, publishes to Kafka (partitioned by tenant ID)
7. **Delivery Worker** consumes from Kafka, calls tenant's webhook URL
8. **Retry Scheduler** re-queues failed deliveries with exponential backoff (30s→1h, max 15 attempts)

### Module Structure

- `common/` - Shared entities (`Event`, `Tenant`, `Delivery`, `DeadLetter`) and JdbcClient repositories
- `ingestion/` - REST controllers and services for tenant registration and event ingestion
- `outbox/` - `OutboxPublisher` scheduled job polling events table
- `delivery/` - `DeliveryWorker` (Kafka consumer), `WebhookClient`, `RetryScheduler`, `BackoffCalculator`

### Key Patterns

- **Outbox pattern**: Events stored in DB first, separate publisher avoids dual-write problem
- **Concurrency**: `FOR UPDATE SKIP LOCKED` allows multiple instances. The publisher holds the locks in a transaction until events are marked published; the retry scheduler claims rows by pushing `next_retry_at` forward before publishing
- **Data access**: JdbcClient (not JPA) for performance - see ADR-0003
- **Idempotency**: Tenant-provided event ID (from body/header) + platform-generated UUID (`webhook-id`)

### Database Tables

- `tenants` - Tenant config (name, idempotencyKeyFrom, idempotencyKeyPath, webhookUrl)
- `events` - Ingested events with idempotency key and JSONB body
- `deliveries` - Delivery attempts with retry scheduling (next_retry_at, attempt_count, status)
- `dead_letters` - Failed deliveries after max retries

### Configuration

Key properties in `application.properties`:
- `outbox.poll-interval-ms` - Publisher polling interval (default: 1000ms)
- `outbox.batch-size` - Events per batch (default: 100)
- `outbox.topic` - Kafka topic name
- `outbox.send-timeout-ms` - Max wait for a Kafka ack (default: 10000ms)
- `retry.poll-interval-ms` - Retry scheduler polling interval (default: 5000ms)
- `retry.batch-size` - Retries per batch (default: 100)
- `retry.claim-lease-ms` - How long an in-progress delivery is hidden from the retry scheduler (default: 300000ms)

## Observability

- `GET /actuator/prometheus` - Prometheus scrape; `webhook_deliveries_{attempted,succeeded,failed}_total`, `webhook_retries_{scheduled,republished}_total`, `webhook_dead_letters_total{reason}`, `webhook_delivery_latency_seconds{outcome}` (see `DeliveryMetrics`)
- `GET /actuator/health` - custom `database` and `kafka` indicators (`health/`); `/actuator/health/readiness` includes both
- Logs are structured JSON (`logging.structured.format.console=logstash`). The correlation ID is the event UUID, set in MDC as `correlationId` (+ `tenantId`) via `CorrelationContext` in ingestion, outbox, delivery worker and retry scheduler; ingestion returns it as `X-Correlation-Id`
- Spring Boot disables metrics export under `@SpringBootTest`; tests that scrape Prometheus must set `management.prometheus.metrics.export.enabled=true`

## ADRs

See `docs/decisions/` for architecture decisions:
- **0001**: Manual Kafka offset commit after writing delivery outcome to DB
- **0002**: Exponential backoff 30s→1h, max 15 attempts
- **0003**: JdbcClient over JPA for performance
- **0004**: Single consolidated PostgreSQL database for all concerns

## Tech Stack

- Java 21, Spring Boot 4.1.1
- PostgreSQL 16 with Flyway migrations
- Apache Kafka 3.7.0
- Testcontainers for integration tests

## Git
- Only commit staged files. Show the commit message before committing.
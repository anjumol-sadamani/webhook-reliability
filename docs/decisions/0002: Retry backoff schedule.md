# ADR 0002: Retry Backoff Schedule

## Status
Accepted

## Context
architecture.md named "exponential backoff" without concrete numbers,
an attempt cap, or a maximum age before dead-lettering.

## Decision
**Any non-2xx response is considered a failure and retried** until max
attempts. 

Delay doubles per attempt, capped at 1 hour, jittered ±20% to avoid
retries synchronizing into bursts:

30s → 1m → 2m → 4m → 8m → 16m → 32m → 1h → 1h → 1h ...

Maximum 15 attempts. After the 15th failed attempt (roughly 8 hours
after first failure, before jitter), the delivery is marked `failed` and
recorded in `dead_letters` instead of scheduled for another retry.

Additionally, on each scheduler poll:
- **Batch limit**: pull a capped number of due rows per poll, not every
  overdue row at once, so a long outage doesn't produce a burst large
  enough to overwhelm Kafka when the tenant recovers.
- **Tenant-level backpressure**: track a rolling failure count per
  tenant. Once it crosses a threshold, stretch that tenant's backoff
  further than the standard schedule, resetting the counter on the next
  successful delivery.

## Consequences
A tenant outage produces a predictable, bounded retry window (~8
hours) rather than retrying indefinitely. Jitter and the batch limit
prevent a recovering endpoint from being hit with every accumulated
retry at once. Tenant-level backpressure means one consistently-failing
tenant doesn't consume disproportionate scheduler and Kafka capacity at
the expense of healthy tenants.

## Future Work (v2)
- **Per-tenant circuit breaker**: Track rolling failure count per tenant.
  Once it crosses a threshold, stretch that tenant's backoff further than
  the standard schedule. Reset the counter on the next successful delivery.
  Deferred from v1 to keep the Delivery Worker simple.
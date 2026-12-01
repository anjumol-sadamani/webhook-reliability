- The outbox pattern and SKIP LOCKED: how events reach Kafka safely
    a field is also enough for outbox pattern to work - earlier I thought it always 
     requires a separate table.

- Sync vs async: why RestClient and virtual threads were enough
    when making httpRequest to another service our service is the client - so we need
    client library. most of them are sync - with java 21 sync is okay since virtual
    threads is there
     async option - WebClient, Java's built-in HttpClient

- Jitter and the thundering herd problem

- One broken tenant slowing everyone down: the noisy neighbor problem and circuit breakers
    tenant level backpressure - need to be accomplished in many ways - one is 
    circuit breaker pattern. others are rate limiting, concurrency limit,
    respect retry-after etc

- Using Claude Code as an engineer: CLAUDE.md, plan mode, and letting it check its own work
- diff b/w @Transactional and TransactionTemplate
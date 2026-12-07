# Integration Test Patterns

## Test Class Structure

```java
class MyFeatureTest extends AbstractIntegrationTest {
    @Autowired
    private MyRepository myRepository;

    @Test
    void myTestCase() throws Exception {
        UUID tenantId = createTenant();
        // test logic
    }
}
```

## AbstractIntegrationTest Provides

- **Containers**: PostgreSQL 16, Kafka 7.6.0 (singleton, shared across tests)
- **Fields**: `JdbcClient jdbc`, `ObjectMapper objectMapper`, `RestClient restClient`, `int port`
- **Helpers**: `createTenant()`, `createKafkaConsumer()`

## HTTP Calls

```java
ResponseEntity<String> response = restClient.post()
    .uri("/api/v1/events/" + tenantId)
    .contentType(MediaType.APPLICATION_JSON)
    .header("X-Custom-Header", "value")
    .body(jsonBody)
    .retrieve()
    .toEntity(String.class);

JsonNode json = objectMapper.readTree(response.getBody());
```

## Direct DB Assertions

```java
Integer count = jdbc.sql("SELECT COUNT(*) FROM events WHERE tenant_id = :tenantId")
    .param("tenantId", tenantId)
    .query(Integer.class)
    .single();
assertThat(count).isEqualTo(1);
```

## Error Testing

```java
assertThatThrownBy(() -> restClient.post()
        .uri("/api/v1/events/" + unknownId)
        .contentType(MediaType.APPLICATION_JSON)
        .body(eventBody)
        .retrieve()
        .toEntity(Void.class))
    .isInstanceOf(HttpClientErrorException.NotFound.class);
// Also: BadRequest.class, Conflict.class
```

## Async Assertions (Awaitility)

```java
AtomicReference<JsonNode> result = new AtomicReference<>();
await().atMost(Duration.ofSeconds(10))
    .pollInterval(Duration.ofMillis(200))
    .untilAsserted(() -> {
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
        for (var record : records) {
            if (record.value().contains("expected")) {
                result.set(objectMapper.readTree(record.value()));
            }
        }
        assertThat(result.get()).isNotNull();
    });
```

## Kafka Assertions

```java
Consumer<String, String> consumer = createKafkaConsumer();
consumer.subscribe(List.of("webhook-events"));
consumer.poll(Duration.ofMillis(100));  // partition assignment
// trigger action, then use Awaitility pattern above
consumer.close();
```

## Cleanup

`@BeforeEach` deletes in FK order: dead_letters → deliveries → events → tenants
# JdbcClient Repository Patterns

## Structure

```java
@Repository
public class FooRepository {
    private final JdbcClient jdbc;

    private static final RowMapper<Foo> ROW_MAPPER = (rs, rowNum) -> new Foo(
        rs.getObject("id", UUID.class),
        rs.getString("name"),
        rs.getTimestamp("created_at").toInstant()
    );

    public FooRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }
}
```

## Query Patterns

### Insert with return
```java
return jdbc.sql("INSERT INTO foos (name) VALUES (:name) RETURNING *")
    .param("name", foo.name())
    .query(ROW_MAPPER)
    .single();
```

### Idempotent insert
```java
jdbc.sql("INSERT INTO foos (key, body) VALUES (:key, :body::jsonb) ON CONFLICT (key) DO NOTHING")
    .param("key", foo.key())
    .param("body", foo.body())
    .update();
```

### Concurrent processing with row locking
```java
return jdbc.sql("""
    SELECT * FROM foos WHERE status = 'pending' AND next_run_at <= now()
    ORDER BY next_run_at LIMIT :limit FOR UPDATE SKIP LOCKED
    """)
    .param("limit", limit)
    .query(ROW_MAPPER)
    .list();
```

### Find optional
```java
return jdbc.sql("SELECT * FROM foos WHERE id = :id")
    .param("id", id)
    .query(ROW_MAPPER)
    .optional();
```

### Update
```java
jdbc.sql("UPDATE foos SET status = 'done', updated_at = now() WHERE id = :id")
    .param("id", id)
    .update();
```

## RowMapper Patterns

```java
// Nullable timestamp
Timestamp ts = rs.getTimestamp("published_at");
ts != null ? ts.toInstant() : null

// Nullable Integer
rs.getObject("status_code", Integer.class)

// Enum: store with .name(), read with valueOf()
.param("status", status.name())
MyEnum.valueOf(rs.getString("status"))
```

## Result Methods

| Method | Use case |
|--------|----------|
| `.single()` | Exactly one row (throws if 0 or >1) |
| `.optional()` | Zero or one row |
| `.list()` | Multiple rows |
| `.update()` | INSERT/UPDATE/DELETE |
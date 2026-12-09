package com.webhook_reliability.history;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.DateTimeException;
import java.util.Base64;
import java.util.UUID;

/**
 * Opaque keyset-pagination position: the (created_at, id) of the last row of a page.
 * Encoded as base64url("<iso-instant>|<uuid>"). Instant.toString keeps microsecond
 * precision, which matches Postgres timestamptz, so no row is skipped or repeated.
 */
record Cursor(Instant createdAt, UUID id) {

    String encode() {
        String raw = createdAt + "|" + id;
        return Base64.getUrlEncoder().withoutPadding().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    static Cursor decode(String encoded) {
        try {
            String raw = new String(Base64.getUrlDecoder().decode(encoded), StandardCharsets.UTF_8);
            int sep = raw.indexOf('|');
            if (sep < 0) {
                throw new IllegalArgumentException();
            }
            return new Cursor(Instant.parse(raw.substring(0, sep)), UUID.fromString(raw.substring(sep + 1)));
        } catch (IllegalArgumentException | DateTimeException e) {
            throw new IllegalArgumentException("Invalid cursor");
        }
    }
}

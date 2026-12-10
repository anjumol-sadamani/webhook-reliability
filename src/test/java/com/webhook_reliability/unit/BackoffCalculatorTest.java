package com.webhook_reliability.unit;

import com.webhook_reliability.delivery.BackoffCalculator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class BackoffCalculatorTest {

    @Test
    void maxAttemptsIs15() {
        assertThat(BackoffCalculator.MAX_ATTEMPTS).isEqualTo(15);
    }

    @ParameterizedTest
    @CsvSource({
        "1, 30",      // first failure -> 30s base
        "2, 60",
        "3, 120",
        "4, 240",
        "5, 480",
        "6, 960",
        "7, 1920",
        "8, 3600",    // 1h base (capped)
    })
    void nextRetryAtReturnsDelayWithinJitterRange(int attemptCount, long baseDelaySeconds) {
        Instant before = Instant.now();
        Instant nextRetry = BackoffCalculator.nextRetryAt(attemptCount);
        Instant after = Instant.now();

        Duration minDelay = Duration.ofMillis((long) (baseDelaySeconds * 1000 * 0.8));
        Duration maxDelay = Duration.ofMillis((long) (baseDelaySeconds * 1000 * 1.2));

        // nextRetry should be between (before + minDelay) and (after + maxDelay)
        assertThat(nextRetry).isAfterOrEqualTo(before.plus(minDelay));
        assertThat(nextRetry).isBeforeOrEqualTo(after.plus(maxDelay));
    }

    @Test
    void fullScheduleSpansAboutEightHours() {
        Duration total = Duration.ZERO;
        // a wait follows every failed attempt except the last, which dead-letters
        for (int attempt = 1; attempt < BackoffCalculator.MAX_ATTEMPTS; attempt++) {
            total = total.plus(Duration.between(Instant.now(), BackoffCalculator.nextRetryAt(attempt)));
        }

        Duration base = Duration.ofSeconds(29_010); // 8h 3m 30s
        assertThat(total).isBetween(
            base.multipliedBy(8).dividedBy(10).minusSeconds(1),
            base.multipliedBy(12).dividedBy(10).plusSeconds(1));
    }

    @Test
    void delaysCappedAtOneHourForHighAttempts() {
        long oneHourSeconds = 3600;

        for (int attempt = 8; attempt <= 15; attempt++) {
            Instant before = Instant.now();
            Instant nextRetry = BackoffCalculator.nextRetryAt(attempt);
            Instant after = Instant.now();

            Duration minDelay = Duration.ofMillis((long) (oneHourSeconds * 1000 * 0.8));
            Duration maxDelay = Duration.ofMillis((long) (oneHourSeconds * 1000 * 1.2));

            assertThat(nextRetry)
                .as("Attempt %d should have 1h base delay", attempt)
                .isAfterOrEqualTo(before.plus(minDelay))
                .isBeforeOrEqualTo(after.plus(maxDelay));
        }
    }

    @Test
    void veryHighAttemptCountDoesNotOverflow() {
        // Attempt counts beyond MAX_ATTEMPTS should still work (capped at 1h)
        Instant before = Instant.now();
        Instant nextRetry = BackoffCalculator.nextRetryAt(100);
        Instant after = Instant.now();

        long oneHourSeconds = 3600;
        Duration minDelay = Duration.ofMillis((long) (oneHourSeconds * 1000 * 0.8));
        Duration maxDelay = Duration.ofMillis((long) (oneHourSeconds * 1000 * 1.2));

        assertThat(nextRetry).isAfterOrEqualTo(before.plus(minDelay));
        assertThat(nextRetry).isBeforeOrEqualTo(after.plus(maxDelay));
    }

    @Test
    void jitterProducesVariation() {
        // Run multiple times and verify we get different results (statistical test)
        int sampleSize = 20;
        Instant[] results = new Instant[sampleSize];

        for (int i = 0; i < sampleSize; i++) {
            results[i] = BackoffCalculator.nextRetryAt(1);
        }

        // Count unique values - with jitter we should have more than 1
        long uniqueCount = java.util.Arrays.stream(results)
            .distinct()
            .count();

        assertThat(uniqueCount)
            .as("Jitter should produce variation across %d samples", sampleSize)
            .isGreaterThan(1);
    }
}
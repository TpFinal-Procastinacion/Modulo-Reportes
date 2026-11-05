package com.mtn.reportes.repository;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StoreRetryTest {

    @Test
    void returnsOnFirstSuccess() {
        AtomicInteger calls = new AtomicInteger();
        assertThat(new StoreRetry(3, 0).call("op", () -> calls.incrementAndGet())).isEqualTo(1);
    }

    @Test
    void givesUpAfterMaxAttempts() {
        AtomicInteger calls = new AtomicInteger();
        assertThatThrownBy(() -> new StoreRetry(3, 0).call("op", () -> {
            calls.incrementAndGet();
            throw new RuntimeException("down");
        })).hasMessage("down");
        assertThat(calls).hasValue(3);
    }
}

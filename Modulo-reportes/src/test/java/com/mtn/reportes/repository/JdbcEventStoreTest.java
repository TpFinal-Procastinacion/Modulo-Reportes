package com.mtn.reportes.repository;

import com.mtn.reportes.event.RecordedEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Instant;
import java.time.LocalDate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class JdbcEventStoreTest {

    private JdbcTemplate jdbc;
    private JdbcEventStore store;

    @BeforeEach
    void setUp() {
        jdbc = mock(JdbcTemplate.class);
        store = new JdbcEventStore(jdbc, "America/Argentina/Buenos_Aires");
    }

    private static RecordedEvent event(Instant occurredAt, Instant receivedAt) {
        return new RecordedEvent("id1", "challenge_started", null, "g1", "c1", occurredAt, receivedAt,
                "{\"eventType\":\"challenge_started\"}");
    }

    @Test
    void returnsTrueWhenTheRowIsInsertedAndFalseWhenItAlreadyExisted() {
        when(jdbc.update(anyString(), any(Object[].class))).thenReturn(1).thenReturn(0);
        RecordedEvent e = event(Instant.parse("2026-11-02T15:00:00Z"), Instant.parse("2026-11-02T15:00:01Z"));

        assertThat(store.save(e)).isTrue();
        assertThat(store.save(e)).isFalse();
    }

    @Test
    void insertsEveryColumnWithEpochMillisDateTextAndJsonbPayload() {
        when(jdbc.update(anyString(), any(Object[].class))).thenReturn(1);
        Instant occurred = Instant.parse("2026-11-02T15:00:00Z");
        Instant received = Instant.parse("2026-11-02T15:00:01Z");

        store.save(event(occurred, received));

        verify(jdbc).update(eq(JdbcEventStore.INSERT_SQL),
                eq("id1"), eq("challenge_started"), eq(null), eq("g1"), eq("c1"),
                eq("2026-11-02"),
                eq(occurred.toEpochMilli()),
                eq(received.toEpochMilli()),
                eq("{\"eventType\":\"challenge_started\"}"));
        assertThat(JdbcEventStore.INSERT_SQL).contains("ingesta.fact_events").contains("ON CONFLICT (event_id) DO NOTHING")
                .contains("CAST(? AS jsonb)");
    }

    @Test
    void eventDateIsTheDayInArgentinaNotInUtc() {
        // 02:30 UTC del 2/11 son las 23:30 del 1/11 en Argentina
        assertThat(store.eventDate(event(Instant.parse("2026-11-02T02:30:00Z"), Instant.now())))
                .isEqualTo(LocalDate.of(2026, 11, 1));
        // 03:00 UTC ya es medianoche del 2/11 en Argentina
        assertThat(store.eventDate(event(Instant.parse("2026-11-02T03:00:00Z"), Instant.now())))
                .isEqualTo(LocalDate.of(2026, 11, 2));
    }

    @Test
    void eventDateUsesReceivedAtWhenTheEventHasNoTimestamp() {
        assertThat(store.eventDate(event(null, Instant.parse("2026-11-02T02:30:00Z"))))
                .isEqualTo(LocalDate.of(2026, 11, 1));
    }

    @Test
    void databaseFailurePropagatesAsRuntimeException() {
        when(jdbc.update(anyString(), any(Object[].class)))
                .thenThrow(new DataAccessResourceFailureException("connection refused"));

        assertThatThrownBy(() -> store.save(event(Instant.now(), Instant.now())))
                .isInstanceOf(RuntimeException.class);
    }
}

package com.mtn.reportes.consumer;

import com.mtn.reportes.event.RecordedEvent;
import com.mtn.reportes.repository.EventStore;
import com.mtn.reportes.repository.InMemoryEventStore;
import com.mtn.reportes.repository.StoreRetry;
import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class EventoConsumerTest {

    private static final long TAG = 7L;

    private Channel channel;
    private InMemoryEventStore store;
    private EventoConsumer consumer;

    @BeforeEach
    void setUp() {
        channel = mock(Channel.class);
        store = new InMemoryEventStore();
        consumer = new EventoConsumer(store, new StoreRetry(3, 0));
    }

    private static org.springframework.amqp.core.Message message(String routingKey, String body) {
        var props = new org.springframework.amqp.core.MessageProperties();
        props.setReceivedRoutingKey(routingKey);
        return new org.springframework.amqp.core.Message(body.getBytes(StandardCharsets.UTF_8), props);
    }

    @Test
    void registersTheEventWithItsFieldsAndAcks() throws Exception {
        EventStore spy = mock(EventStore.class);
        when(spy.save(any())).thenReturn(true);
        consumer = new EventoConsumer(spy, new StoreRetry(3, 0));

        consumer.handle(message("streak_broken",
                "{\"eventType\":\"streak_broken\",\"userId\":\"u1\",\"groupId\":\"g1\",\"timestamp\":\"2026-10-27T12:00:00Z\"}"),
                channel, TAG);

        ArgumentCaptor<RecordedEvent> captor = ArgumentCaptor.forClass(RecordedEvent.class);
        verify(spy).save(captor.capture());
        RecordedEvent e = captor.getValue();
        assertThat(e.eventType()).isEqualTo("streak_broken");
        assertThat(e.userId()).isEqualTo("u1");
        assertThat(e.groupId()).isEqualTo("g1");
        assertThat(e.occurredAt()).isEqualTo(Instant.parse("2026-10-27T12:00:00Z"));
        assertThat(e.payload()).contains("\"userId\":\"u1\"");
        verify(channel).basicAck(TAG, false);
    }

    @Test
    void registersEventsOfAnyTypeIncludingFutureOnes() throws Exception {
        consumer.handle(message("focus_session_completed",
                "{\"eventType\":\"focus_session_completed\",\"userId\":\"u1\",\"durationMinutes\":25}"), channel, TAG);
        consumer.handle(message("challenge_started",
                "{\"eventType\":\"challenge_started\",\"groupId\":\"g1\",\"challengeId\":\"c1\"}"), channel, TAG + 1);

        assertThat(store.countsByType()).containsEntry("focus_session_completed", 1L).containsEntry("challenge_started", 1L);
        verify(channel).basicAck(TAG, false);
        verify(channel).basicAck(TAG + 1, false);
    }

    @Test
    void usesTheRoutingKeyWhenTheBodyHasNoEventType() throws Exception {
        consumer.handle(message("member_joined", "{\"groupId\":\"g1\",\"userId\":\"u2\"}"), channel, TAG);

        assertThat(store.countsByType()).containsEntry("member_joined", 1L);
        verify(channel).basicAck(TAG, false);
    }

    @Test
    void sameMessageDeliveredTwiceIsCountedOnceAndBothAreAcked() throws Exception {
        String body = "{\"eventType\":\"streak_milestone\",\"userId\":\"u1\",\"streakDays\":7,\"timestamp\":\"2026-10-27T12:00:00Z\"}";

        consumer.handle(message("streak_milestone", body), channel, TAG);
        consumer.handle(message("streak_milestone", body), channel, TAG + 1);

        assertThat(store.size()).isEqualTo(1);
        verify(channel).basicAck(TAG, false);
        verify(channel).basicAck(TAG + 1, false);
    }

    @Test
    void invalidJsonGoesToTheDeadLetterQueue() throws Exception {
        consumer.handle(message("streak_broken", "esto no es json"), channel, TAG);

        verify(channel).basicNack(TAG, false, false);
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
        assertThat(store.size()).isZero();
    }

    @Test
    void jsonThatIsNotAnObjectGoesToTheDeadLetterQueue() throws Exception {
        consumer.handle(message("streak_broken", "[1,2,3]"), channel, TAG);

        verify(channel).basicNack(TAG, false, false);
    }

    @Test
    void retriesWhenTheStoreFailsAndThenSucceeds() throws Exception {
        EventStore flaky = mock(EventStore.class);
        when(flaky.save(any())).thenThrow(new RuntimeException("db caida")).thenReturn(true);
        consumer = new EventoConsumer(flaky, new StoreRetry(3, 0));

        consumer.handle(message("streak_broken", "{\"eventType\":\"streak_broken\",\"userId\":\"u1\"}"), channel, TAG);

        verify(flaky, times(2)).save(any());
        verify(channel).basicAck(TAG, false);
    }

    @Test
    void storeDownAfterAllRetriesGoesToTheDeadLetterQueue() throws Exception {
        EventStore down = mock(EventStore.class);
        when(down.save(any())).thenThrow(new RuntimeException("db caida"));
        consumer = new EventoConsumer(down, new StoreRetry(3, 0));

        consumer.handle(message("streak_broken", "{\"eventType\":\"streak_broken\",\"userId\":\"u1\"}"), channel, TAG);

        verify(down, times(3)).save(any());
        verify(channel).basicNack(TAG, false, false);
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
    }

    @Test
    void invalidTimestampIsKeptAsNullButTheEventIsStillRegistered() throws Exception {
        EventStore spy = mock(EventStore.class);
        when(spy.save(any())).thenReturn(true);
        consumer = new EventoConsumer(spy, new StoreRetry(3, 0));

        consumer.handle(message("streak_broken", "{\"eventType\":\"streak_broken\",\"timestamp\":\"ayer\"}"), channel, TAG);

        ArgumentCaptor<RecordedEvent> captor = ArgumentCaptor.forClass(RecordedEvent.class);
        verify(spy).save(captor.capture());
        assertThat(captor.getValue().occurredAt()).isNull();
        verify(channel).basicAck(TAG, false);
    }

    @Test
    void messageReturnedFromTheDeadLetterQueueKeepsItsEventId() throws Exception {
        String body = "{\"eventType\":\"streak_broken\",\"userId\":\"u1\",\"timestamp\":\"2026-11-02T12:00:00Z\"}";

        consumer.handle(message("streak_broken", body), channel, TAG);
        // Reprocesado: vuelve directo a reportes.eventos, con otra routing key
        consumer.handle(message("reportes.eventos", body), channel, TAG + 1);

        assertThat(store.size()).isEqualTo(1);
        verify(channel).basicAck(TAG, false);
        verify(channel).basicAck(TAG + 1, false);
    }

    @Test
    void eventIdDependsOnEventTypeAndBody() {
        assertThat(EventoConsumer.eventIdOf("a", "{}")).isEqualTo(EventoConsumer.eventIdOf("a", "{}"));
        assertThat(EventoConsumer.eventIdOf("a", "{}")).isNotEqualTo(EventoConsumer.eventIdOf("b", "{}"));
        verifyNoInteractions(channel);
    }
}

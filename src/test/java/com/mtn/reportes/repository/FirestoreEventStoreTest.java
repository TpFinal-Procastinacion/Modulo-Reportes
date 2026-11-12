package com.mtn.reportes.repository;

import com.google.api.core.ApiFutures;
import com.google.api.gax.grpc.GrpcStatusCode;
import com.google.api.gax.rpc.ApiExceptionFactory;
import com.google.cloud.Timestamp;
import com.google.cloud.firestore.CollectionReference;
import com.google.cloud.firestore.DocumentReference;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.firestore.WriteResult;
import com.mtn.reportes.event.RecordedEvent;
import io.grpc.Status;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class FirestoreEventStoreTest {

    private DocumentReference doc;
    private FirestoreEventStore store;

    @BeforeEach
    void setUp() {
        Firestore firestore = mock(Firestore.class);
        CollectionReference collection = mock(CollectionReference.class);
        doc = mock(DocumentReference.class);
        when(firestore.collection("report_events")).thenReturn(collection);
        when(collection.document("id1")).thenReturn(doc);
        store = new FirestoreEventStore(firestore, "report_events", "America/Argentina/Buenos_Aires");
    }

    private static RecordedEvent event(Instant occurredAt, Instant receivedAt) {
        return new RecordedEvent("id1", "streak_broken", "u1", null, null, occurredAt, receivedAt,
                "{\"eventType\":\"streak_broken\",\"userId\":\"u1\",\"previousStreak\":7,\"currentStreak\":2}");
    }

    @Test
    @SuppressWarnings("unchecked")
    void createsOneDocumentPerEventIdWithTimestampsDateAndPayloadAsMap() {
        when(doc.create(anyMap())).thenReturn(ApiFutures.immediateFuture(mock(WriteResult.class)));
        Instant occurred = Instant.parse("2026-11-02T15:00:00.123Z");
        Instant received = Instant.parse("2026-11-02T15:00:01Z");

        assertThat(store.save(event(occurred, received))).isTrue();

        ArgumentCaptor<Map<String, Object>> captor = ArgumentCaptor.forClass(Map.class);
        verify(doc).create(captor.capture());
        Map<String, Object> saved = captor.getValue();
        assertThat(saved)
                .containsEntry("eventId", "id1")
                .containsEntry("eventType", "streak_broken")
                .containsEntry("userId", "u1")
                .containsEntry("groupId", null)
                .containsEntry("eventDate", "2026-11-02")
                .containsEntry("occurredAt", Timestamp.ofTimeSecondsAndNanos(occurred.getEpochSecond(), occurred.getNano()))
                .containsEntry("receivedAt", Timestamp.ofTimeSecondsAndNanos(received.getEpochSecond(), 0))
                .containsKey("recordedAt");
        assertThat((Map<String, Object>) saved.get("payload"))
                .containsEntry("previousStreak", 7)
                .containsEntry("currentStreak", 2);
    }

    @Test
    void returnsFalseWhenTheDocumentAlreadyExists() {
        when(doc.create(anyMap())).thenReturn(ApiFutures.immediateFailedFuture(
                ApiExceptionFactory.createException(new RuntimeException("ya existe"),
                        GrpcStatusCode.of(Status.Code.ALREADY_EXISTS), false)));

        assertThat(store.save(event(Instant.parse("2026-11-02T15:00:00Z"), Instant.now()))).isFalse();
    }

    @Test
    void otherFirestoreErrorsAreThrownSoTheConsumerRetries() {
        when(doc.create(anyMap())).thenReturn(ApiFutures.immediateFailedFuture(
                ApiExceptionFactory.createException(new RuntimeException("sin conexion"),
                        GrpcStatusCode.of(Status.Code.UNAVAILABLE), true)));

        assertThatThrownBy(() -> store.save(event(Instant.parse("2026-11-02T15:00:00Z"), Instant.now())))
                .isInstanceOf(RuntimeException.class);
    }

    @Test
    void eventDateUsesArgentinaTimeAndFallsBackToReceivedAt() {
        // 02:30 UTC del 1/11 son las 23:30 del 31/10 en Argentina
        assertThat(store.eventDate(event(Instant.parse("2026-11-01T02:30:00Z"), Instant.now())))
                .hasToString("2026-10-31");
        assertThat(store.eventDate(event(null, Instant.parse("2026-11-02T15:00:00Z"))))
                .hasToString("2026-11-02");
        assertThat(store.toDocument(event(null, Instant.parse("2026-11-02T15:00:00Z"))))
                .containsEntry("occurredAt", null);
    }
}

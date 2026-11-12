package com.mtn.reportes.repository;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import com.google.cloud.Timestamp;
import com.google.cloud.firestore.FieldValue;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.firestore.FirestoreException;
import com.mtn.reportes.event.RecordedEvent;
import io.grpc.Status;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Guarda los eventos en Firestore, en la colección {@code reportes.firestore.collection}
 * (por defecto {@code report_events}). Se activa con REPORTES_STORE=firestore.
 *
 * Un documento por evento, con el eventId como id del documento. Idempotencia: se escribe con
 * create(), que falla con ALREADY_EXISTS si el documento ya está; en ese caso save devuelve false y
 * el mensaje repetido no se cuenta doble.
 * Si Firestore falla o no responde a tiempo, lanza una RuntimeException: el consumidor reintenta y,
 * si sigue fallando, manda el mensaje a la cola de fallidos.
 *
 * La colección no la escucha el Módulo de eventos (escucha users, groups, members y challenges), así
 * que escribir acá no genera eventos nuevos.
 */
@Slf4j
@Component
@ConditionalOnProperty(name = "reportes.store", havingValue = "firestore")
public class FirestoreEventStore implements EventStore {

    static final long WRITE_TIMEOUT_SECONDS = 10;

    private final Firestore firestore;
    private final String collection;
    private final ZoneId zone;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public FirestoreEventStore(Firestore firestore,
                               @Value("${reportes.firestore.collection:report_events}") String collection,
                               @Value("${reportes.zone:America/Argentina/Buenos_Aires}") String zone) {
        this.firestore = firestore;
        this.collection = collection;
        this.zone = ZoneId.of(zone);
    }

    @Override
    public boolean save(RecordedEvent event) {
        Map<String, Object> doc = toDocument(event);
        try {
            firestore.collection(collection).document(event.eventId())
                    .create(doc)
                    .get(WRITE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            if (isAlreadyExists(e)) {
                return false;
            }
            throw new IllegalStateException("Firestore no pudo guardar el evento: " + e.getCause(), e);
        } catch (TimeoutException e) {
            throw new IllegalStateException("Firestore no respondió en " + WRITE_TIMEOUT_SECONDS + " s", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrumpido mientras se guardaba en Firestore", e);
        }
        log.info("Evento registrado: eventType={}, userId={}, groupId={}, eventDate={}",
                event.eventType(), event.userId(), event.groupId(), doc.get("eventDate"));
        return true;
    }

    /**
     * Mismos datos que la tabla fact_events de PostgreSQL, con tipos de Firestore: fechas como
     * Timestamp y el JSON del evento como mapa (así se ve campo por campo en la consola de Firebase).
     */
    Map<String, Object> toDocument(RecordedEvent event) {
        Map<String, Object> doc = new HashMap<>();
        doc.put("eventId", event.eventId());
        doc.put("eventType", event.eventType());
        doc.put("userId", event.userId());
        doc.put("groupId", event.groupId());
        doc.put("challengeId", event.challengeId());
        doc.put("eventDate", eventDate(event).toString());   // 'YYYY-MM-DD'
        doc.put("occurredAt", timestamp(event.occurredAt()));
        doc.put("receivedAt", timestamp(event.receivedAt()));
        doc.put("recordedAt", FieldValue.serverTimestamp());
        doc.put("payload", payloadMap(event.payload()));
        return doc;
    }

    /** El "día" del evento en la zona configurada: según occurredAt, o receivedAt si no vino. */
    LocalDate eventDate(RecordedEvent event) {
        Instant when = event.occurredAt() != null ? event.occurredAt() : event.receivedAt();
        return when.atZone(zone).toLocalDate();
    }

    private Map<String, Object> payloadMap(String payload) {
        try {
            return objectMapper.readValue(payload, new TypeReference<>() { });
        } catch (JsonProcessingException e) {
            // El consumidor ya validó que es un objeto JSON; no debería pasar.
            throw new IllegalArgumentException("payload no es un objeto JSON", e);
        }
    }

    private static Timestamp timestamp(Instant instant) {
        return instant == null ? null : Timestamp.ofTimeSecondsAndNanos(instant.getEpochSecond(), instant.getNano());
    }

    static boolean isAlreadyExists(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause()) {
            if (t instanceof ApiException api && api.getStatusCode().getCode() == StatusCode.Code.ALREADY_EXISTS) {
                return true;
            }
            if (t instanceof FirestoreException fe && fe.getStatus() != null
                    && fe.getStatus().getCode() == Status.Code.ALREADY_EXISTS) {
                return true;
            }
        }
        return false;
    }
}

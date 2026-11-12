package com.mtn.reportes.repository;

import com.mtn.reportes.event.RecordedEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Guarda los eventos en memoria y loguea cada uno. Sirve para probar la conexión con el broker
 * sin base de datos; se pierde todo al reiniciar. Se reemplaza poniendo REPORTES_STORE=db o firestore.
 */
@Slf4j
@Component
@ConditionalOnProperty(name = "reportes.store", havingValue = "memory", matchIfMissing = true)
public class InMemoryEventStore implements EventStore {

    private final Map<String, RecordedEvent> events = new ConcurrentHashMap<>();

    @Override
    public boolean save(RecordedEvent event) {
        if (events.putIfAbsent(event.eventId(), event) != null) {
            return false;
        }
        log.info("Evento registrado: eventType={}, userId={}, groupId={}, occurredAt={}, totalPorTipo={}",
                event.eventType(), event.userId(), event.groupId(), event.occurredAt(), countsByType());
        return true;
    }

    public int size() {
        return events.size();
    }

    public Map<String, Long> countsByType() {
        Map<String, Long> counts = new TreeMap<>();
        events.values().forEach(e -> counts.merge(e.eventType(), 1L, Long::sum));
        return counts;
    }
}

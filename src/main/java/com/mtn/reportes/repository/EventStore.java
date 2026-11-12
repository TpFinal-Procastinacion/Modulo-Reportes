package com.mtn.reportes.repository;

import com.mtn.reportes.event.RecordedEvent;

/**
 * Dónde se guardan los eventos para las estadísticas (la DB de reportes y analytics).
 *
 * Es el límite entre la parte del broker y la de la base de datos: el consumidor solo conoce esta
 * interfaz. La implementación se elige con REPORTES_STORE: {@code memory} ({@link InMemoryEventStore},
 * por defecto), {@code db} ({@link JdbcEventStore}, PostgreSQL) o {@code firestore}
 * ({@link FirestoreEventStore}).
 *
 * Contrato que espera el consumidor:
 * <ul>
 *   <li>Devolver {@code true} si lo guardó y {@code false} si ese {@code eventId} ya estaba
 *       (entrega repetida): en los dos casos el mensaje se confirma.</li>
 *   <li>Lanzar una RuntimeException si la base falla: el consumidor reintenta y, si sigue
 *       fallando, el mensaje va a la cola de fallidos sin perderse.</li>
 * </ul>
 */
public interface EventStore {

    boolean save(RecordedEvent event);
}

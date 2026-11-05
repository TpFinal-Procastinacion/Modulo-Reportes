package com.mtn.reportes.repository;

import com.mtn.reportes.event.RecordedEvent;

/**
 * Dónde se guardan los eventos para las estadísticas (la DB de reportes y analytics).
 *
 * Es el límite entre la parte del broker y la de la base de datos: el consumidor solo conoce esta
 * interfaz. Para conectar la base real, crear una implementación anotada con
 * {@code @Component @ConditionalOnProperty(name = "reportes.store", havingValue = "db")}
 * y desplegar con {@code REPORTES_STORE=db}. Mientras tanto se usa {@link InMemoryEventStore}.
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

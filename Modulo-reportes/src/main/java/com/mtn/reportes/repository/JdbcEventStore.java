package com.mtn.reportes.repository;

import com.mtn.reportes.config.DbStoreConfig;
import com.mtn.reportes.event.RecordedEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;

/**
 * Guarda los eventos en PostgreSQL, en {@code ingesta.fact_events}. Se activa con REPORTES_STORE=db.
 *
 * Sigue la convención de la base anti_procrastinacion: timestamps en epoch ms (BIGINT) y el día como
 * TEXT 'YYYY-MM-DD'.
 *
 * Idempotencia: event_id es la clave primaria y el INSERT usa ON CONFLICT DO NOTHING, así que un
 * mensaje entregado dos veces queda una sola vez (save devuelve false la segunda).
 * Si la base falla, JdbcTemplate lanza DataAccessException (una RuntimeException): el consumidor
 * reintenta y, si sigue fallando, manda el mensaje a la cola de fallidos.
 */
@Slf4j
@Component
@ConditionalOnProperty(name = "reportes.store", havingValue = "db")
public class JdbcEventStore implements EventStore {

    static final String INSERT_SQL = "INSERT INTO " + DbStoreConfig.SCHEMA + ".fact_events "
            + "(event_id, event_type, user_id, group_id, challenge_id, event_date, occurred_at, received_at, payload) "
            + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS jsonb)) "
            + "ON CONFLICT (event_id) DO NOTHING";

    private final JdbcTemplate jdbc;
    private final ZoneId zone;

    public JdbcEventStore(JdbcTemplate jdbc,
                          @Value("${reportes.zone:America/Argentina/Buenos_Aires}") String zone) {
        this.jdbc = jdbc;
        this.zone = ZoneId.of(zone);
    }

    @Override
    public boolean save(RecordedEvent event) {
        String eventDate = eventDate(event).toString();   // ISO: 'YYYY-MM-DD'
        int rows = jdbc.update(INSERT_SQL,
                event.eventId(),
                event.eventType(),
                event.userId(),
                event.groupId(),
                event.challengeId(),
                eventDate,
                epochMillis(event.occurredAt()),
                epochMillis(event.receivedAt()),
                event.payload());
        if (rows == 1) {
            log.info("Evento registrado: eventType={}, userId={}, groupId={}, eventDate={}",
                    event.eventType(), event.userId(), event.groupId(), eventDate);
        }
        return rows == 1;
    }

    /** El "día" del evento en la zona configurada: según occurredAt, o receivedAt si no vino. */
    LocalDate eventDate(RecordedEvent event) {
        Instant when = event.occurredAt() != null ? event.occurredAt() : event.receivedAt();
        return when.atZone(zone).toLocalDate();
    }

    private static Long epochMillis(Instant instant) {
        return instant == null ? null : instant.toEpochMilli();
    }
}

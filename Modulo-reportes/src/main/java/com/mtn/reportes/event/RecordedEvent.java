package com.mtn.reportes.event;

import java.time.Instant;

/**
 * Un evento del Módulo de eventos tal como lo registra reportes.
 *
 * @param eventId    identificador estable del mensaje (hash de eventType + cuerpo): si RabbitMQ
 *                   entrega el mismo mensaje dos veces, tiene el mismo eventId y no se cuenta doble
 * @param eventType  tipo de evento (streak_broken, challenge_started, ...)
 * @param userId     usuario del evento, si lo tiene (null en eventos de grupo)
 * @param groupId    grupo del evento, si lo tiene (null en eventos de usuario)
 * @param challengeId desafío del evento, si lo tiene (challenge_started / challenge_ended)
 * @param occurredAt cuándo pasó, según el timestamp del evento (null si no vino o no se pudo leer)
 * @param receivedAt cuándo lo recibió reportes
 * @param payload    el JSON completo, para estadísticas que necesiten otros campos
 */
public record RecordedEvent(
        String eventId,
        String eventType,
        String userId,
        String groupId,
        String challengeId,
        Instant occurredAt,
        Instant receivedAt,
        String payload) {
}

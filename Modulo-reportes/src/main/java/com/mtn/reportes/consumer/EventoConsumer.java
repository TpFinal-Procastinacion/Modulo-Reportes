package com.mtn.reportes.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mtn.reportes.config.RabbitMqConfig;
import com.mtn.reportes.event.RecordedEvent;
import com.mtn.reportes.repository.EventStore;
import com.mtn.reportes.repository.StoreRetry;
import com.rabbitmq.client.Channel;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.HexFormat;

/**
 * Registra cada evento que publica el Módulo de eventos, sea del tipo que sea.
 *
 * ACK manual (ver RabbitMqConfig):
 * <ul>
 *   <li>Guardado (o ya estaba guardado)            → ACK</li>
 *   <li>JSON inválido o sin eventType              → NACK sin requeue → reportes.eventos.dlq</li>
 *   <li>La base falla después de los reintentos    → NACK sin requeue → reportes.eventos.dlq</li>
 * </ul>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class EventoConsumer {

    private final EventStore eventStore;
    private final StoreRetry retry;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @RabbitListener(queues = RabbitMqConfig.REPORTES_QUEUE)
    public void handle(Message message,
                       Channel channel,
                       @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {

        String routingKey = message.getMessageProperties().getReceivedRoutingKey();
        String body = new String(message.getBody(), StandardCharsets.UTF_8);

        JsonNode json;
        try {
            json = objectMapper.readTree(body);
        } catch (IOException e) {
            json = null;
        }
        if (json == null || !json.isObject()) {
            log.error("Evento rechazado: JSON invalido routingKey={}", routingKey);
            channel.basicNack(deliveryTag, false, false);
            return;
        }

        String eventType = firstText(text(json, "eventType"), routingKey);
        if (eventType == null) {
            log.error("Evento rechazado: sin eventType routingKey={}", routingKey);
            channel.basicNack(deliveryTag, false, false);
            return;
        }

        RecordedEvent event = new RecordedEvent(
                eventIdOf(eventType, body),
                eventType,
                text(json, "userId"),
                text(json, "groupId"),
                text(json, "challengeId"),
                instantOf(text(json, "timestamp")),
                Instant.now(),
                body);

        try {
            boolean saved = retry.call("eventType=" + eventType, () -> eventStore.save(event));
            if (!saved) {
                log.info("Evento repetido, ya estaba registrado: eventType={}, eventId={}", eventType, event.eventId());
            }
        } catch (RuntimeException e) {
            log.error("No se pudo registrar el evento, va a la cola de fallidos: eventType={}, userId={}, groupId={}, error={}",
                    eventType, event.userId(), event.groupId(), e.getMessage());
            channel.basicNack(deliveryTag, false, false);
            return;
        }

        channel.basicAck(deliveryTag, false);
    }

    private static String text(JsonNode json, String field) {
        JsonNode node = json.get(field);
        return node != null && node.isValueNode() && StringUtils.hasText(node.asText()) ? node.asText() : null;
    }

    private static String firstText(String preferred, String fallback) {
        if (StringUtils.hasText(preferred)) {
            return preferred;
        }
        return StringUtils.hasText(fallback) ? fallback : null;
    }

    private static Instant instantOf(String timestamp) {
        try {
            return timestamp == null ? null : Instant.parse(timestamp);
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    /**
     * Mismo mensaje entregado dos veces → mismo eventId, así la base no lo cuenta doble.
     * Usa el eventType (no la routing key): un mensaje devuelto desde la cola de fallidos llega con
     * otra routing key y tiene que seguir teniendo el mismo eventId.
     */
    static String eventIdOf(String eventType, String body) {
        try {
            MessageDigest sha = MessageDigest.getInstance("SHA-256");
            sha.update(String.valueOf(eventType).getBytes(StandardCharsets.UTF_8));
            sha.update((byte) '\n');
            sha.update(body.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(sha.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}

package com.mtn.reportes.config;

import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.nio.charset.StandardCharsets;

/**
 * Topología del broker para reportes.
 *
 * El Módulo de eventos publica cada evento una sola vez en el exchange {@value #EVENTS_EXCHANGE}
 * (tipo topic, routing key = eventType). RabbitMQ entrega una copia a cada cola conectada:
 * las 7 colas del Módulo de notificaciones y {@value #REPORTES_QUEUE}, que recibe todos los
 * eventos ({@value #ALL_EVENTS}). Así reportes registra todo sin quitarle mensajes a notificaciones.
 *
 * El exchange debe declararse igual en los tres módulos (topic, durable): si los argumentos
 * difieren, RabbitMQ rechaza la declaración (PRECONDITION_FAILED).
 */
@Configuration
public class RabbitMqConfig {

    public static final String EVENTS_EXCHANGE = "eventos";
    public static final String REPORTES_QUEUE = "reportes.eventos";
    public static final String REPORTES_DLQ = REPORTES_QUEUE + ".dlq";
    public static final String ALL_EVENTS = "#";

    public RabbitMqConfig(
            @Value("${spring.rabbitmq.host:}") String host,
            @Value("${spring.rabbitmq.port:}") String port,
            @Value("${spring.rabbitmq.username:}") String username,
            @Value("${spring.rabbitmq.password:}") String password) {
        requireNonBlank(host, "RABBITMQ_HOST");
        requireNonBlank(port, "RABBITMQ_PORT");
        requireNonBlank(username, "RABBITMQ_USER");
        requireNonBlank(password, "RABBITMQ_PASS");
    }

    @Bean
    public TopicExchange eventsExchange() {
        return new TopicExchange(EVENTS_EXCHANGE, true, false);
    }

    /** Cola propia de reportes: lo que el consumidor rechaza va a {@value #REPORTES_DLQ}. */
    @Bean
    public Queue reportesQueue() {
        return QueueBuilder.durable(REPORTES_QUEUE)
                .deadLetterExchange("")
                .deadLetterRoutingKey(REPORTES_DLQ)
                .build();
    }

    @Bean
    public Queue reportesDlq() {
        return QueueBuilder.durable(REPORTES_DLQ).build();
    }

    @Bean
    public Binding reportesBinding(Queue reportesQueue, TopicExchange eventsExchange) {
        return BindingBuilder.bind(reportesQueue).to(eventsExchange).with(ALL_EVENTS);
    }

    /** Entrega el cuerpo como String sin importar el content-type: el consumidor parsea el JSON. */
    public MessageConverter listenerMessageConverter() {
        return new MessageConverter() {
            @Override
            public Message toMessage(Object object, MessageProperties properties) {
                return new Message(String.valueOf(object).getBytes(StandardCharsets.UTF_8), properties);
            }

            @Override
            public Object fromMessage(Message message) {
                return new String(message.getBody(), StandardCharsets.UTF_8);
            }
        };
    }

    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(ConnectionFactory connectionFactory) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setAcknowledgeMode(AcknowledgeMode.MANUAL);
        factory.setMessageConverter(listenerMessageConverter());
        // Una excepción no prevista no debe reencolar el mensaje en bucle: va a la DLQ.
        factory.setDefaultRequeueRejected(false);
        return factory;
    }

    private static void requireNonBlank(String value, String environmentVariableName) {
        if (value == null || value.isBlank()) {
            throw new MissingEnvironmentVariableException(environmentVariableName);
        }
    }
}

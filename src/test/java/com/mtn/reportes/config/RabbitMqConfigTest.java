package com.mtn.reportes.config;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

class RabbitMqConfigTest {

    private final RabbitMqConfig config = new RabbitMqConfig("localhost", "5672", "user", "pass");

    @Test
    void exchangeIsDurableTopicNamedEventos() {
        TopicExchange exchange = config.eventsExchange();
        assertThat(exchange.getName()).isEqualTo("eventos");
        assertThat(exchange.isDurable()).isTrue();
        assertThat(exchange.isAutoDelete()).isFalse();
    }

    @Test
    void reportesQueueIsDurableAndDeadLettersToItsDlq() {
        Queue queue = config.reportesQueue();
        assertThat(queue.getName()).isEqualTo("reportes.eventos");
        assertThat(queue.isDurable()).isTrue();
        assertThat(queue.getArguments())
                .containsEntry("x-dead-letter-exchange", "")
                .containsEntry("x-dead-letter-routing-key", "reportes.eventos.dlq");
        assertThat(config.reportesDlq().getName()).isEqualTo("reportes.eventos.dlq");
    }

    @Test
    void reportesQueueReceivesEveryEventFromTheExchange() {
        Binding binding = config.reportesBinding(config.reportesQueue(), config.eventsExchange());
        assertThat(binding.getExchange()).isEqualTo("eventos");
        assertThat(binding.getDestination()).isEqualTo("reportes.eventos");
        assertThat(binding.getRoutingKey()).isEqualTo("#");
    }

    @Test
    void listenerFactoryUsesManualAckAndDoesNotRequeueFailures() {
        SimpleRabbitListenerContainerFactory factory = config.rabbitListenerContainerFactory(mock(ConnectionFactory.class));
        assertThat(ReflectionTestUtils.getField(factory, "acknowledgeMode")).isEqualTo(AcknowledgeMode.MANUAL);
        assertThat(ReflectionTestUtils.getField(factory, "defaultRequeueRejected")).isEqualTo(Boolean.FALSE);
    }

    @Test
    void missingRabbitVariableFailsWithItsName() {
        assertThatThrownBy(() -> new RabbitMqConfig("", "5672", "u", "p"))
                .isInstanceOf(MissingEnvironmentVariableException.class)
                .hasMessageContaining("RABBITMQ_HOST");
    }
}

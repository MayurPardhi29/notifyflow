
package com.notifyflow.consumer.config;

import com.notifyflow.common.constants.RabbitMQConstants;
import com.notifyflow.common.constants.ReliabilityConstants;

import java.util.Map;

import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitMQConfig {

    @Bean
    public MessageConverter messageConverter() {
        return new JacksonJsonMessageConverter();
    }

    // Main application exchange

    @Bean
    public DirectExchange directExchange() {
        return new DirectExchange(
                RabbitMQConstants.DIRECT_EXCHANGE
        );
    }

    private Queue createMainQueue(String name, String dlqKey) {
        return new Queue(
                name,
                true,
                false,
                false,
                Map.of(
                        "x-dead-letter-exchange", ReliabilityConstants.DLX,
                        "x-dead-letter-routing-key", dlqKey
                )
        );
    }

    // Main queues

    @Bean
    public Queue emailQueue() {
        return createMainQueue(
                RabbitMQConstants.EMAIL_QUEUE,
                ReliabilityConstants.EMAIL_DLQ_KEY
        );
    }

    @Bean
    public Queue inAppQueue() {
        return createMainQueue(
                RabbitMQConstants.INAPP_QUEUE,
                ReliabilityConstants.INAPP_DLQ_KEY
        );
    }

    @Bean
    public Queue auditQueue() {
        return createMainQueue(
                RabbitMQConstants.AUDIT_QUEUE,
                ReliabilityConstants.AUDIT_DLQ_KEY
        );
    }

    @Bean
    public Queue userEventsQueue() {
        return createMainQueue(
                RabbitMQConstants.USER_EVENTS_QUEUE,
                ReliabilityConstants.USER_EVENTS_DLQ_KEY
        );
    }

    @Bean
    public Queue notificationEventsQueue() {
        return createMainQueue(
                RabbitMQConstants.NOTIFICATION_EVENTS_QUEUE,
                ReliabilityConstants.NOTIFICATION_EVENTS_DLQ_KEY
        );
    }

    @Bean
    public Queue allEventsQueue() {
        return createMainQueue(
                RabbitMQConstants.ALL_EVENTS_QUEUE,
                ReliabilityConstants.ALL_EVENTS_DLQ_KEY
        );
    }

    // Direct exchange bindings for user.registered

    @Bean
    public Binding emailBinding() {
        return BindingBuilder.bind(emailQueue())
                .to(directExchange())
                .with(RabbitMQConstants.USER_REGISTERED);
    }

    @Bean
    public Binding inAppBinding() {
        return BindingBuilder.bind(inAppQueue())
                .to(directExchange())
                .with(RabbitMQConstants.USER_REGISTERED);
    }

    @Bean
    public Binding auditBinding() {
        return BindingBuilder.bind(auditQueue())
                .to(directExchange())
                .with(RabbitMQConstants.USER_REGISTERED);
    }

    // Dead-letter exchange

    @Bean
    public DirectExchange deadLetterExchange() {
        return new DirectExchange(
                ReliabilityConstants.DLX,
                true,
                false
        );
    }

    // Dead-letter queues

    @Bean
    public Queue emailDlq() {
        return new Queue(ReliabilityConstants.EMAIL_DLQ, true);
    }

    @Bean
    public Queue inAppDlq() {
        return new Queue(ReliabilityConstants.INAPP_DLQ, true);
    }

    @Bean
    public Queue auditDlq() {
        return new Queue(ReliabilityConstants.AUDIT_DLQ, true);
    }

    @Bean
    public Queue userEventsDlq() {
        return new Queue(ReliabilityConstants.USER_EVENTS_DLQ, true);
    }

    @Bean
    public Queue notificationEventsDlq() {
        return new Queue(
                ReliabilityConstants.NOTIFICATION_EVENTS_DLQ,
                true
        );
    }

    @Bean
    public Queue allEventsDlq() {
        return new Queue(ReliabilityConstants.ALL_EVENTS_DLQ, true);
    }

    // Explicit DLX bindings

    @Bean
    public Binding emailDlqBinding() {
        return BindingBuilder.bind(emailDlq())
                .to(deadLetterExchange())
                .with(ReliabilityConstants.EMAIL_DLQ_KEY);
    }

    @Bean
    public Binding inAppDlqBinding() {
        return BindingBuilder.bind(inAppDlq())
                .to(deadLetterExchange())
                .with(ReliabilityConstants.INAPP_DLQ_KEY);
    }

    @Bean
    public Binding auditDlqBinding() {
        return BindingBuilder.bind(auditDlq())
                .to(deadLetterExchange())
                .with(ReliabilityConstants.AUDIT_DLQ_KEY);
    }

    @Bean
    public Binding userEventsDlqBinding() {
        return BindingBuilder.bind(userEventsDlq())
                .to(deadLetterExchange())
                .with(ReliabilityConstants.USER_EVENTS_DLQ_KEY);
    }

    @Bean
    public Binding notificationEventsDlqBinding() {
        return BindingBuilder.bind(notificationEventsDlq())
                .to(deadLetterExchange())
                .with(ReliabilityConstants.NOTIFICATION_EVENTS_DLQ_KEY);
    }

    @Bean
    public Binding allEventsDlqBinding() {
        return BindingBuilder.bind(allEventsDlq())
                .to(deadLetterExchange())
                .with(ReliabilityConstants.ALL_EVENTS_DLQ_KEY);
    }

    // Email retry queues

    private Queue createEmailRetryQueue(String queueName, int ttl) {
        return QueueBuilder.durable(queueName)
                .withArgument("x-message-ttl", ttl)
                .withArgument("x-dead-letter-exchange", "")
                .withArgument(
                        "x-dead-letter-routing-key",
                        RabbitMQConstants.EMAIL_QUEUE
                )
                .build();
    }

    @Bean
    public Queue emailRetry10sQueue() {
        return createEmailRetryQueue(
                ReliabilityConstants.EMAIL_RETRY_10S_QUEUE,
                ReliabilityConstants.EMAIL_RETRY_10S_TTL
        );
    }

    @Bean
    public Queue emailRetry30sQueue() {
        return createEmailRetryQueue(
                ReliabilityConstants.EMAIL_RETRY_30S_QUEUE,
                ReliabilityConstants.EMAIL_RETRY_30S_TTL
        );
    }

    @Bean
    public Queue emailRetry60sQueue() {
        return createEmailRetryQueue(
                ReliabilityConstants.EMAIL_RETRY_60S_QUEUE,
                ReliabilityConstants.EMAIL_RETRY_60S_TTL
        );
    }

    // Idempotency test queue

    @Bean
    public Queue idempotencyTestQueue() {
        return new Queue(
                RabbitMQConstants.IDEMPOTENCY_TEST_QUEUE,
                true
        );
    }

    @Bean
    public SimpleRabbitListenerContainerFactory
    idempotencyTestListenerFactory(
            ConnectionFactory connectionFactory,
            MessageConverter messageConverter) {

        SimpleRabbitListenerContainerFactory factory =
                new SimpleRabbitListenerContainerFactory();

        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(messageConverter);
        factory.setAcknowledgeMode(AcknowledgeMode.MANUAL);
        factory.setConcurrentConsumers(1);
        factory.setMaxConcurrentConsumers(1);
        factory.setPrefetchCount(1);

        return factory;
    }

    // Email retry listener factory

    @Bean
    public SimpleRabbitListenerContainerFactory emailRetryListenerFactory(
            ConnectionFactory connectionFactory,
            MessageConverter messageConverter) {

        SimpleRabbitListenerContainerFactory factory =
                new SimpleRabbitListenerContainerFactory();

        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(messageConverter);
        factory.setAcknowledgeMode(AcknowledgeMode.MANUAL);
        factory.setConcurrentConsumers(2);
        factory.setMaxConcurrentConsumers(5);
        factory.setPrefetchCount(10);

        // Fatal conversion failures must not be endlessly requeued.
        factory.setDefaultRequeueRejected(false);

        return factory;
    }

    // Dead-letter test queue

    @Bean
    public Queue deadLetterTestQueue() {
        return createMainQueue(
                RabbitMQConstants.DEADLETTER_TEST_QUEUE,
                ReliabilityConstants.DEADLETTER_TEST_DLQ_KEY
        );
    }

    @Bean
    public Queue deadLetterTestDlq() {
        return new Queue(
                ReliabilityConstants.DEADLETTER_TEST_DLQ,
                true
        );
    }

    @Bean
    public Binding deadLetterTestDlqBinding() {
        return BindingBuilder.bind(deadLetterTestDlq())
                .to(deadLetterExchange())
                .with(ReliabilityConstants.DEADLETTER_TEST_DLQ_KEY);
    }
}

package com.notifyflow.producer.config;

import com.notifyflow.common.constants.RabbitMQConstants;
import com.notifyflow.common.constants.ReliabilityConstants;
import java.util.Map;

import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitMQConfig {

    // Exchanges
    @Bean
    public DirectExchange directExchange() {
        return new DirectExchange(
                RabbitMQConstants.DIRECT_EXCHANGE
        );
    }

    @Bean
    public FanoutExchange fanoutExchange() {
        return new FanoutExchange(
                RabbitMQConstants.FANOUT_EXCHANGE
        );
    }

    @Bean
    public TopicExchange topicExchange() {
        return new TopicExchange(
                RabbitMQConstants.TOPIC_EXCHANGE
        );
    }

    // Queues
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

    @Bean
    public DirectExchange deadLetterExchange() {
        return new DirectExchange(ReliabilityConstants.DLX);
    }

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
        return new Queue(ReliabilityConstants.NOTIFICATION_EVENTS_DLQ, true);
    }

    @Bean
    public Queue allEventsDlq() {
        return new Queue(ReliabilityConstants.ALL_EVENTS_DLQ, true);
    }

    // DLQ bindings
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

    // Direct Bindings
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

    // Fanout Bindings
    @Bean
    public Binding emailFanoutBinding() {
        return BindingBuilder.bind(emailQueue())
                .to(fanoutExchange());
    }

    @Bean
    public Binding inAppFanoutBinding() {
        return BindingBuilder.bind(inAppQueue())
                .to(fanoutExchange());
    }

    @Bean
    public Binding auditFanoutBinding() {
        return BindingBuilder.bind(auditQueue())
                .to(fanoutExchange());
    }

    // Topic Bindings
    @Bean
    public Binding userEventsBinding() {
        return BindingBuilder.bind(userEventsQueue())
                .to(topicExchange())
                .with(RabbitMQConstants.USER_ROUTING_PATTERN);
    }

    @Bean
    public Binding notificationEventsBinding() {
        return BindingBuilder.bind(notificationEventsQueue())
                .to(topicExchange())
                .with(RabbitMQConstants.NOTIFICATION_ROUTING_PATTERN);
    }

    @Bean
    public Binding allEventsBinding() {
        return BindingBuilder.bind(allEventsQueue())
                .to(topicExchange())
                .with(RabbitMQConstants.ALL_ROUTING_PATTERN);
    }

    // JSON Message Converter
    @Bean
    public MessageConverter messageConverter() {
        return new JacksonJsonMessageConverter();
    }


    @Bean
    public RabbitTemplate rabbitTemplate(
            ConnectionFactory connectionFactory,
            MessageConverter messageConverter
    ) {
        RabbitTemplate rabbitTemplate = new RabbitTemplate(connectionFactory);

        rabbitTemplate.setMessageConverter(messageConverter);
        rabbitTemplate.setMandatory(true);

        rabbitTemplate.setReturnsCallback(returned -> {
            System.err.println("\n========== MESSAGE RETURNED ==========");
            System.err.println("Exchange: " + returned.getExchange());
            System.err.println("Routing Key: " + returned.getRoutingKey());
            System.err.println("Reply Code: " + returned.getReplyCode());
            System.err.println("Reply Text: " + returned.getReplyText());
        });

        return rabbitTemplate;
    }

    @Bean
    public Queue idempotencyTestQueue() {
        return new Queue(
                RabbitMQConstants.IDEMPOTENCY_TEST_QUEUE,
                true
        );
    }

    @Bean
    public Binding idempotencyTestBinding(
            @Qualifier("idempotencyTestQueue") Queue queue,
            @Qualifier("directExchange") DirectExchange exchange
    ) {
        return BindingBuilder
                .bind(queue)
                .to(exchange)
                .with(RabbitMQConstants.IDEMPOTENCY_TEST_ROUTING_KEY);
    }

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
    public Binding deadLetterTestBinding(
            @Qualifier("deadLetterTestQueue") Queue queue,
            @Qualifier("directExchange") DirectExchange exchange
    ) {
        return BindingBuilder
                .bind(queue)
                .to(exchange)
                .with(RabbitMQConstants.DEADLETTER_TEST_ROUTING_KEY);
    }

    @Bean
    public Binding deadLetterTestDlqBinding() {
        return BindingBuilder
                .bind(deadLetterTestDlq())
                .to(deadLetterExchange())
                .with(ReliabilityConstants.DEADLETTER_TEST_DLQ_KEY);
    }
}
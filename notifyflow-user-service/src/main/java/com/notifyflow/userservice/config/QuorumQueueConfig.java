package com.notifyflow.userservice.config;

import com.notifyflow.common.constants.RabbitMQConstants;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import jakarta.annotation.PostConstruct;

@Configuration
public class QuorumQueueConfig {


    @PostConstruct
    public void verifyConfigLoaded() {
        System.out.println(
                "========== QUORUM QUEUE CONFIG LOADED =========="
        );
    }
    public static final String QUORUM_QUEUE =
            "notifyflow.quorum.test.queue";

    @Bean
    public Queue quorumTestQueue() {
        return QueueBuilder
                .durable(QUORUM_QUEUE)
                .quorum()
                .build();
    }

    @Bean
    public DirectExchange quorumTestExchange() {
        return new DirectExchange(
                RabbitMQConstants.DIRECT_EXCHANGE,
                true,
                false
        );
    }

    @Bean
    public Binding quorumTestBinding() {
        return BindingBuilder
                .bind(quorumTestQueue())
                .to(quorumTestExchange())
                .with(RabbitMQConstants.USER_REGISTERED);
    }
}
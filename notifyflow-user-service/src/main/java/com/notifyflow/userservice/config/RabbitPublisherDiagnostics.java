package com.notifyflow.userservice.config;

import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitPublisherDiagnostics {

    @Bean
    public ApplicationRunner checkRabbitPublisherConfiguration(
            ConnectionFactory connectionFactory,
            RabbitTemplate rabbitTemplate) {

        return args -> {

            System.out.println("========== RABBITMQ PUBLISHER DIAGNOSTICS ==========");

            System.out.println(
                    "ConnectionFactory class: "
                            + connectionFactory.getClass().getName()
            );

            System.out.println(
                    "RabbitTemplate uses same ConnectionFactory: "
                            + (rabbitTemplate.getConnectionFactory() == connectionFactory)
            );

            if (connectionFactory instanceof CachingConnectionFactory cachingFactory) {

                System.out.println(
                        "Correlated Publisher Confirms Enabled: "
                                + cachingFactory.isPublisherConfirms()
                );

                System.out.println(
                        "Simple Publisher Confirms Enabled: "
                                + cachingFactory.isSimplePublisherConfirms()
                );

                System.out.println(
                        "Publisher Returns Enabled: "
                                + cachingFactory.isPublisherReturns()
                );

            } else {
                System.out.println(
                        "WARNING: ConnectionFactory is not CachingConnectionFactory"
                );
            }

            System.out.println("=====================================================");
        };
    }
}
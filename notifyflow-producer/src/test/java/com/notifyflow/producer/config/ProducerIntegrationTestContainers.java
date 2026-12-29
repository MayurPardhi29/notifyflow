package com.notifyflow.producer.config;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.rabbitmq.RabbitMQContainer;

public abstract class ProducerIntegrationTestContainers {

    protected static final RabbitMQContainer RABBITMQ =
            new RabbitMQContainer("rabbitmq:4-management")
                    .withAdminUser("notifyflow")
                    .withAdminPassword("local_dev_password");

    static {
        RABBITMQ.start();
    }

    @DynamicPropertySource
    static void registerRabbitProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.rabbitmq.host", RABBITMQ::getHost);
        registry.add("spring.rabbitmq.port", RABBITMQ::getAmqpPort);
        registry.add("spring.rabbitmq.username", RABBITMQ::getAdminUsername);
        registry.add("spring.rabbitmq.password", RABBITMQ::getAdminPassword);
        registry.add("spring.rabbitmq.virtual-host", () -> "/");

        registry.add(
                "spring.rabbitmq.publisher-confirm-type",
                () -> "correlated"
        );
        registry.add("spring.rabbitmq.publisher-returns", () -> "true");
        registry.add("spring.rabbitmq.template.mandatory", () -> "true");
    }
}
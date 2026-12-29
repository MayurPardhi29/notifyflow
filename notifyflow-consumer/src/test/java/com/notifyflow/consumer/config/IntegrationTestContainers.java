
package com.notifyflow.consumer.config;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.rabbitmq.RabbitMQContainer;

public abstract class IntegrationTestContainers {

    protected static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:17")
                    .withDatabaseName("notifyflow_test")
                    .withUsername("test_user")
                    .withPassword("test_password");

    protected static final RabbitMQContainer RABBITMQ =
            new RabbitMQContainer("rabbitmq:4-management")
                    .withAdminUser("notifyflow")
                    .withAdminPassword("local_dev_password");

    static {
        POSTGRES.start();
        RABBITMQ.start();
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {

        registry.add(
                "spring.datasource.url",
                POSTGRES::getJdbcUrl
        );
        registry.add(
                "spring.datasource.username",
                POSTGRES::getUsername
        );
        registry.add(
                "spring.datasource.password",
                POSTGRES::getPassword
        );

        registry.add(
                "spring.rabbitmq.host",
                RABBITMQ::getHost
        );
        registry.add(
                "spring.rabbitmq.port",
                RABBITMQ::getAmqpPort
        );
        registry.add(
                "spring.rabbitmq.username",
                RABBITMQ::getAdminUsername
        );
        registry.add(
                "spring.rabbitmq.password",
                RABBITMQ::getAdminPassword
        );

        registry.add(
                "spring.rabbitmq.virtual-host",
                () -> "/"
        );

        registry.add(
                "spring.jpa.hibernate.ddl-auto",
                () -> "create-drop"
        );
        registry.add(
                "spring.jpa.show-sql",
                () -> "false"
        );
    }
}

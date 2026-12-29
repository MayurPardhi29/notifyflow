
package com.notifyflow.userservice.config;

import com.notifyflow.consumer.NotifyflowConsumerApplication;
import com.notifyflow.userservice.NotifyflowUserServiceApplication;
import com.notifyflow.userservice.dto.CreateUserRequest;
import com.notifyflow.userservice.entity.OutboxEvent;
import com.notifyflow.userservice.entity.OutboxStatus;
import com.notifyflow.userservice.repository.OutboxEventRepository;
import com.notifyflow.userservice.repository.UserRepository;
import com.notifyflow.userservice.service.UserRegistrationService;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;

import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes = NotifyflowUserServiceApplication.class)
class EndToEndNotificationFlowIntegrationTests
        extends IntegrationTestContainers {

    private static ConfigurableApplicationContext consumerContext;

    @Autowired
    private UserRegistrationService registrationService;

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private OutboxEventRepository outboxRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeAll
    static void startConsumerApplication() {

        consumerContext = new SpringApplicationBuilder(
                NotifyflowConsumerApplication.class
        )
                .web(WebApplicationType.NONE)
                .run(
                        "--spring.datasource.url=" + POSTGRES.getJdbcUrl(),
                        "--spring.datasource.username=" + POSTGRES.getUsername(),
                        "--spring.datasource.password=" + POSTGRES.getPassword(),

                        "--spring.rabbitmq.host=" + RABBITMQ.getHost(),
                        "--spring.rabbitmq.port=" + RABBITMQ.getAmqpPort(),
                        "--spring.rabbitmq.username=" + RABBITMQ.getAdminUsername(),
                        "--spring.rabbitmq.password=" + RABBITMQ.getAdminPassword(),
                        "--spring.rabbitmq.virtual-host=/",

                        "--spring.jpa.hibernate.ddl-auto=update",
                        "--server.port=0",
                        "--spring.main.banner-mode=off"
                );
    }

    @AfterAll
    static void stopConsumerApplication() {

        if (consumerContext != null) {
            consumerContext.close();
        }
    }

    @Test
    void userRegistrationShouldReachAllThreeConsumers() throws Exception {

        // 1. Register a unique user through the actual service.
        String email =
                "e2e-" + UUID.randomUUID() + "@notifyflow.test";

        var response = registrationService.register(
                new CreateUserRequest("E2E Integration User", email)
        );

        assertNotNull(response.id());
        assertTrue(userRepository.existsByEmail(email));

        // 2. Verify that the outbox event is published.
        OutboxEvent outboxEvent = await()
                .pollInterval(Duration.ofMillis(500))
                .atMost(Duration.ofSeconds(45))
                .until(
                        () -> outboxRepository.findAll()
                                .stream()
                                .filter(event ->
                                        event.getPayload().contains(email)
                                )
                                .findFirst()
                                .orElse(null),
                        event -> event != null
                                && event.getStatus() == OutboxStatus.PUBLISHED
                );

        assertEquals(
                OutboxStatus.PUBLISHED,
                outboxEvent.getStatus()
        );

        // 3. Extract the actual event ID from the JSON payload.
        UUID eventId = UUID.fromString(
                objectMapper.readTree(outboxEvent.getPayload())
                        .get("eventId")
                        .asText()
        );

        assertNotNull(eventId);

        // 4. Wait until all three real consumers process the event.
        await()
                .pollInterval(Duration.ofMillis(500))
                .atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> {

                    List<String> consumers =
                            jdbcTemplate.queryForList(
                                    """
                                    SELECT consumer_name
                                    FROM processed_events
                                    WHERE event_id = ?
                                    ORDER BY consumer_name
                                    """,
                                    String.class,
                                    eventId
                            );

                    assertEquals(
                            List.of("AUDIT", "EMAIL", "INAPP"),
                            consumers,
                            "All three consumers must process the same event"
                    );
                });

        // 5. Final verification.
        Integer processedCount = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM processed_events
                WHERE event_id = ?
                """,
                Integer.class,
                eventId
        );

        assertEquals(3, processedCount);

        System.out.println("========================================");
        System.out.println("NOTIFYFLOW E2E TEST PASSED");
        System.out.println("User ID: " + response.id());
        System.out.println("Outbox ID: " + outboxEvent.getId());
        System.out.println("Event ID: " + eventId);
        System.out.println("Consumers: AUDIT, EMAIL, INAPP");
        System.out.println("Processed count: " + processedCount);
        System.out.println("========================================");
    }
}

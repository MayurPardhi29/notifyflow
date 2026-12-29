
package com.notifyflow.userservice;

import com.notifyflow.userservice.config.IntegrationTestContainers;
import com.notifyflow.userservice.config.QuorumQueueConfig;
import com.notifyflow.userservice.dto.CreateUserRequest;
import com.notifyflow.userservice.entity.OutboxEvent;
import com.notifyflow.userservice.entity.OutboxStatus;
import com.notifyflow.userservice.repository.OutboxEventRepository;
import com.notifyflow.userservice.repository.UserRepository;
import com.notifyflow.userservice.service.UserRegistrationService;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest
class UserOutboxIntegrationTests extends IntegrationTestContainers {

    @Autowired
    private UserRegistrationService registrationService;

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private OutboxEventRepository outboxRepository;

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Test
    void registrationPersistsUserAndOutboxRecord() {
        String email = uniqueEmail();

        registrationService.register(
                new CreateUserRequest("Integration User", email)
        );

        assertTrue(userRepository.existsByEmail(email));

        assertTrue(outboxRepository.findAll().stream()
                .anyMatch(event -> event.getPayload().contains(email)));
    }

    @Test
    void userAndOutboxAreRolledBackTogether() {
        String email = uniqueEmail();

        long usersBefore = userRepository.count();
        long outboxBefore = outboxRepository.count();

        TransactionTemplate transaction =
                new TransactionTemplate(transactionManager);

        assertThrows(IllegalStateException.class, () ->
                transaction.execute(status -> {
                    registrationService.register(
                            new CreateUserRequest("Rollback User", email)
                    );

                    throw new IllegalStateException(
                            "force transaction rollback"
                    );
                })
        );

        assertEquals(usersBefore, userRepository.count());
        assertEquals(outboxBefore, outboxRepository.count());
        assertFalse(userRepository.existsByEmail(email));
    }

    @Test
    void duplicateEmailIsRejectedWithoutCreatingAnotherOutboxEvent() {
        String email = uniqueEmail();

        registrationService.register(
                new CreateUserRequest("First User", email)
        );

        long outboxAfterFirst = outboxRepository.count();

        assertThrows(ResponseStatusException.class, () ->
                registrationService.register(
                        new CreateUserRequest("Duplicate User", email)
                )
        );

        assertEquals(
                1,
                userRepository.findAll().stream()
                        .filter(user -> user.getEmail().equals(email))
                        .count()
        );

        assertEquals(outboxAfterFirst, outboxRepository.count());
    }


    @Test
    void scheduledPublisherConfirmsAndRoutesOutboxEventToRabbitMq() {

        // Warm up RabbitMQ before creating the outbox event.
        Boolean connectionOpen = rabbitTemplate.execute(
                channel -> channel.isOpen()
        );

        assertTrue(
                Boolean.TRUE.equals(connectionOpen),
                "RabbitMQ connection should be open"
        );

        String email = uniqueEmail();

        registrationService.register(
                new CreateUserRequest("Publisher Test", email)
        );

        // Wait until the scheduled publisher confirms publication.
        await()
                .pollInterval(Duration.ofMillis(500))
                .atMost(Duration.ofSeconds(45))
                .untilAsserted(() -> {

                    OutboxEvent event = outboxRepository.findAll()
                            .stream()
                            .filter(e -> e.getPayload().contains(email))
                            .findFirst()
                            .orElseThrow();

                    assertEquals(
                            OutboxStatus.PUBLISHED,
                            event.getStatus(),
                            "Outbox event should reach PUBLISHED state"
                    );
                });

        AtomicReference<Message> matchingMessage =
                new AtomicReference<>();

        await()
                .pollInterval(Duration.ofMillis(500))
                .atMost(Duration.ofSeconds(15))
                .until(() -> {

                    Message message = rabbitTemplate.receive(
                            QuorumQueueConfig.QUORUM_QUEUE
                    );

                    if (message != null &&
                            new String(
                                    message.getBody(),
                                    StandardCharsets.UTF_8
                            ).contains(email)) {

                        matchingMessage.set(message);
                        return true;
                    }

                    return false;
                });

        assertNotNull(matchingMessage.get());

        assertTrue(
                new String(
                        matchingMessage.get().getBody(),
                        StandardCharsets.UTF_8
                ).contains(email)
        );
    }

    @Test
    void unroutablePublicationIsNotMarkedPublishedAndEntersRetryState() {
        OutboxEvent event = new OutboxEvent(
                "TEST",
                UUID.randomUUID(),
                "UNROUTABLE_TEST",
                com.notifyflow.common.constants.RabbitMQConstants.DIRECT_EXCHANGE,
                "notifyflow.integration.missing.route",
                "{\"test\":\"unroutable-outbox-event\"}"
        );

        outboxRepository.saveAndFlush(event);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            OutboxEvent stored = outboxRepository
                    .findById(event.getId())
                    .orElseThrow();

            assertEquals(OutboxStatus.PENDING, stored.getStatus());
            assertEquals(1, stored.getRetryCount());
        });
    }

    private String uniqueEmail() {
        return "test-" + UUID.randomUUID() + "@notifyflow.test";
    }
}


package com.notifyflow.consumer;

import com.notifyflow.common.constants.RabbitMQConstants;
import com.notifyflow.common.constants.ReliabilityConstants;
import com.notifyflow.common.event.NotificationEvent;
import com.notifyflow.consumer.config.IntegrationTestContainers;
import com.notifyflow.consumer.dto.ReplayResponse;
import com.notifyflow.consumer.repository.DlqReplayAuditRepository;
import com.notifyflow.consumer.service.DlqReplayService;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.web.server.ResponseStatusException;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class DlqReplayIntegrationTests extends IntegrationTestContainers {

    @Autowired
    private DlqReplayService dlqReplayService;

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private DlqReplayAuditRepository auditRepository;

    @BeforeEach
    void cleanQueues() {
        purgeQueue(ReliabilityConstants.EMAIL_DLQ);
        purgeQueue(RabbitMQConstants.EMAIL_QUEUE);
    }

    @Test
    void successfulReplayPublishesMessageAndPersistsAudit() {

        UUID eventId = UUID.randomUUID();
        String originalCorrelationId = UUID.randomUUID().toString();

        publishPermanentFailure(eventId, originalCorrelationId);
        awaitEmailDlqMessage();

        ReplayResponse response =
                dlqReplayService.replay(ReliabilityConstants.EMAIL_DLQ);

        assertEquals(eventId, response.eventId());
        assertEquals("REPLAYED", response.status());
        assertEquals(1, response.replayCount());

        assertEquals(
                originalCorrelationId,
                response.originalCorrelationId()
        );

        assertNotNull(response.replayCorrelationId());
        assertNotEquals(
                originalCorrelationId,
                response.replayCorrelationId()
        );

        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> {
                    var audits =
                            auditRepository.findByEventIdOrderByRequestedAtDesc(
                                    eventId
                            );

                    assertFalse(audits.isEmpty());

                    var audit = audits.getFirst();

                    assertEquals("REPLAYED", audit.getStatus().name());
                    assertEquals(1, audit.getReplayCount());
                    assertEquals(
                            originalCorrelationId,
                            audit.getOriginalCorrelationId()
                    );
                    assertEquals(
                            response.replayCorrelationId(),
                            audit.getReplayCorrelationId()
                    );
                });
    }

    @Test
    void replayStopsWhenMaximumAttemptsAreReached() {

        UUID eventId = UUID.randomUUID();
        String correlationId = UUID.randomUUID().toString();

        jdbcTemplate.update(
                """
                INSERT INTO dlq_replay_state
                    (id, event_id, source_queue, replay_count, updated_at)
                VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)
                """,
                UUID.randomUUID(),
                eventId,
                ReliabilityConstants.EMAIL_DLQ,
                ReliabilityConstants.MAX_REPLAY_ATTEMPTS
        );

        publishPermanentFailure(eventId, correlationId);
        awaitEmailDlqMessage();

        ReplayResponse response =
                dlqReplayService.replay(ReliabilityConstants.EMAIL_DLQ);

        assertEquals("MAX_REPLAY_ATTEMPTS", response.status());

        assertEquals(
                ReliabilityConstants.MAX_REPLAY_ATTEMPTS,
                response.replayCount()
        );

        assertNull(response.replayCorrelationId());

        assertTrue(
                queueMessageCount(ReliabilityConstants.EMAIL_DLQ) > 0,
                "Message should remain in the DLQ"
        );

        var audits =
                auditRepository.findByEventIdOrderByRequestedAtDesc(eventId);

        assertFalse(audits.isEmpty());

        assertEquals(
                "MAX_REPLAY_ATTEMPTS",
                audits.getFirst().getStatus().name()
        );
    }

    @Test
    void unsupportedDlqIsRejected() {

        ResponseStatusException exception = assertThrows(
                ResponseStatusException.class,
                () -> dlqReplayService.replay("unsupported.queue")
        );

        assertEquals(400, exception.getStatusCode().value());
    }

    @Test
    void emptyDlqReturnsNotFound() {

        ResponseStatusException exception = assertThrows(
                ResponseStatusException.class,
                () -> dlqReplayService.replay(
                        ReliabilityConstants.EMAIL_DLQ
                )
        );

        assertEquals(404, exception.getStatusCode().value());
    }

    @Test
    void messageWithoutDeadLetterHistoryIsRejectedAndRequeued() {

        UUID eventId = UUID.randomUUID();

        NotificationEvent event = new NotificationEvent(
                eventId,
                "Message without dead-letter history",
                Instant.now()
        );

        // Direct publication deliberately omits both origin and x-death.
        rabbitTemplate.convertAndSend(
                "",
                ReliabilityConstants.EMAIL_DLQ,
                event
        );

        awaitEmailDlqMessage();

        ResponseStatusException exception = assertThrows(
                ResponseStatusException.class,
                () -> dlqReplayService.replay(
                        ReliabilityConstants.EMAIL_DLQ
                )
        );

        assertEquals(400, exception.getStatusCode().value());

        assertTrue(
                queueMessageCount(ReliabilityConstants.EMAIL_DLQ) > 0,
                "Invalid message must remain in the DLQ"
        );
    }

    private void publishPermanentFailure(
            UUID eventId,
            String correlationId
    ) {

        NotificationEvent event = new NotificationEvent(
                eventId,
                "[PERMANENT-FAIL] DLQ replay integration test",
                Instant.now()
        );

        rabbitTemplate.convertAndSend(
                "",
                RabbitMQConstants.EMAIL_QUEUE,
                event,
                message -> {
                    message.getMessageProperties()
                            .setCorrelationId(correlationId);
                    return message;
                }
        );
    }

    private void awaitEmailDlqMessage() {
        await().atMost(Duration.ofSeconds(15))
                .untilAsserted(() ->
                        assertTrue(
                                queueMessageCount(
                                        ReliabilityConstants.EMAIL_DLQ
                                ) > 0,
                                "Expected a message in the email DLQ"
                        )
                );
    }

    private int queueMessageCount(String queueName) {
        return rabbitTemplate.execute(
                channel -> channel.queueDeclarePassive(queueName)
                        .getMessageCount()
        );
    }

    private void purgeQueue(String queueName) {
        rabbitTemplate.execute(channel -> {
            channel.queuePurge(queueName);
            return null;
        });
    }
}

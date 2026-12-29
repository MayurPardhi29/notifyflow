
package com.notifyflow.consumer;

import com.notifyflow.common.constants.RabbitMQConstants;
import com.notifyflow.common.constants.ReliabilityConstants;
import com.notifyflow.common.event.NotificationEvent;
import com.notifyflow.consumer.config.IntegrationTestContainers;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class EmailRetryLifecycleIntegrationTests
        extends IntegrationTestContainers {

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void cleanQueues() {

        rabbitTemplate.execute(channel -> {

            channel.queuePurge(RabbitMQConstants.EMAIL_QUEUE);

            channel.queuePurge(
                    ReliabilityConstants.EMAIL_RETRY_10S_QUEUE
            );

            channel.queuePurge(
                    ReliabilityConstants.EMAIL_RETRY_30S_QUEUE
            );

            channel.queuePurge(
                    ReliabilityConstants.EMAIL_RETRY_60S_QUEUE
            );

            channel.queuePurge(
                    ReliabilityConstants.EMAIL_DLQ
            );

            return null;
        });
    }

    @Test
    @Timeout(value = 160, unit = TimeUnit.SECONDS)
    void completeRetryLifecycleMovesMessageThroughAllRetryQueuesToDlq()
            throws Exception {

        UUID eventId = UUID.randomUUID();

        String originalCorrelationId =
                UUID.randomUUID().toString();

        NotificationEvent event = new NotificationEvent(
                eventId,
                "[REPLAY-FAIL] Complete retry lifecycle integration test",
                Instant.now()
        );

        // 1. Publish the original event.
        rabbitTemplate.convertAndSend(
                "",
                RabbitMQConstants.EMAIL_QUEUE,
                event,
                message -> {

                    message.getMessageProperties()
                            .setCorrelationId(originalCorrelationId);

                    return message;
                }
        );

        // 2. First failure: retry count 1, 10-second queue.
        awaitQueueHasMessage(
                ReliabilityConstants.EMAIL_RETRY_10S_QUEUE,
                Duration.ofSeconds(8)
        );

        assertEquals(
                1,
                queueMessageCount(
                        ReliabilityConstants.EMAIL_RETRY_10S_QUEUE
                ),
                "First retry should enter the 10-second queue"
        );

        // 3. Second failure: retry count 2, 30-second queue.
        awaitQueueHasMessage(
                ReliabilityConstants.EMAIL_RETRY_30S_QUEUE,
                Duration.ofSeconds(18)
        );

        assertEquals(
                1,
                queueMessageCount(
                        ReliabilityConstants.EMAIL_RETRY_30S_QUEUE
                ),
                "Second retry should enter the 30-second queue"
        );

        // 4. Third failure: retry count 3, 60-second queue.
        awaitQueueHasMessage(
                ReliabilityConstants.EMAIL_RETRY_60S_QUEUE,
                Duration.ofSeconds(38)
        );

        assertEquals(
                1,
                queueMessageCount(
                        ReliabilityConstants.EMAIL_RETRY_60S_QUEUE
                ),
                "Third retry should enter the 60-second queue"
        );

        // 5. Fourth delivery fails. Retry limit is exhausted.
        awaitQueueHasMessage(
                ReliabilityConstants.EMAIL_DLQ,
                Duration.ofSeconds(68)
        );

        // 6. Read the final DLQ message.
        Message dlqMessage = rabbitTemplate.receive(
                ReliabilityConstants.EMAIL_DLQ,
                2_000
        );

        assertNotNull(
                dlqMessage,
                "Message should reach the final email DLQ"
        );

        MessageProperties properties =
                dlqMessage.getMessageProperties();

        // 7. Verify business event identity.
        String body = new String(
                dlqMessage.getBody(),
                StandardCharsets.UTF_8
        );

        assertTrue(
                body.contains(eventId.toString()),
                "Original event ID must be preserved"
        );

        // 8. Verify correlation identity.
        assertEquals(
                originalCorrelationId,
                properties.getCorrelationId(),
                "Original correlation ID must survive all retries"
        );

        // 9. Verify final retry count.
        Object retryCount = properties.getHeaders().get(
                ReliabilityConstants.EMAIL_RETRY_COUNT_HEADER
        );

        assertInstanceOf(Number.class, retryCount);

        assertEquals(
                3,
                ((Number) retryCount).intValue(),
                "Final DLQ message must retain retry count 3"
        );

        // 10. Verify failure metadata.
        assertEquals(
                "TRANSIENT_RETRIES_EXHAUSTED",
                properties.getHeaders().get(
                        ReliabilityConstants.FAILURE_TYPE_HEADER
                )
        );

        // 11. Failed business processing must not create
        // an idempotency record.
        assertEquals(
                0,
                processedCount(eventId),
                "Failed email processing must not be marked as processed"
        );

        // 12. All retry queues should now be empty.
        assertEquals(
                0,
                queueMessageCount(
                        ReliabilityConstants.EMAIL_RETRY_10S_QUEUE
                )
        );

        assertEquals(
                0,
                queueMessageCount(
                        ReliabilityConstants.EMAIL_RETRY_30S_QUEUE
                )
        );

        assertEquals(
                0,
                queueMessageCount(
                        ReliabilityConstants.EMAIL_RETRY_60S_QUEUE
                )
        );
    }

    private void awaitQueueHasMessage(
            String queueName,
            Duration timeout
    ) {

        await()
                .pollInterval(Duration.ofMillis(100))
                .atMost(timeout)
                .untilAsserted(() ->
                        assertTrue(
                                queueMessageCount(queueName) > 0,
                                "Expected a message in " + queueName
                        )
                );
    }

    private int queueMessageCount(String queueName) {

        return rabbitTemplate.execute(
                channel -> channel.queueDeclarePassive(queueName)
                        .getMessageCount()
        );
    }

    private int processedCount(UUID eventId) {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM processed_events
                WHERE event_id = ?
                  AND consumer_name = 'EMAIL'
                """,
                Integer.class,
                eventId
        );
    }
}

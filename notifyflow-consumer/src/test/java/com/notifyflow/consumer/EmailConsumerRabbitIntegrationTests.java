
package com.notifyflow.consumer;

import com.notifyflow.common.constants.RabbitMQConstants;
import com.notifyflow.common.constants.ReliabilityConstants;
import com.notifyflow.common.event.NotificationEvent;
import com.notifyflow.consumer.config.IntegrationTestContainers;
import com.notifyflow.consumer.service.EmailRetryPublisher;
import org.junit.jupiter.api.Test;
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
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class EmailConsumerRabbitIntegrationTests
        extends IntegrationTestContainers {

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private EmailRetryPublisher retryPublisher;

    @Test
    void realEmailListenerConsumesAndPersistsProcessedEvent() {
        UUID eventId = UUID.randomUUID();

        NotificationEvent event = new NotificationEvent(
                eventId,
                "Testcontainers real RabbitMQ delivery",
                Instant.now()
        );

        rabbitTemplate.convertAndSend(
                "",
                RabbitMQConstants.EMAIL_QUEUE,
                event
        );

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertEquals(1, processedCount(eventId))
        );
    }

    @Test
    void permanentFailureIsPublishedToEmailDlqWithFailureHeaders() {
        NotificationEvent event = new NotificationEvent(
                UUID.randomUUID(),
                "[PERMANENT-FAIL] unsupported integration-test format",
                Instant.now()
        );

        rabbitTemplate.convertAndSend(
                "",
                RabbitMQConstants.EMAIL_QUEUE,
                event
        );

        AtomicReference<Message> received = new AtomicReference<>();

        await().atMost(Duration.ofSeconds(15)).until(() -> {
            Message message =
                    rabbitTemplate.receive(ReliabilityConstants.EMAIL_DLQ);

            if (message != null) {
                received.set(message);
                return true;
            }

            return false;
        });

        Message dlqMessage = received.get();

        assertNotNull(dlqMessage);

        assertEquals(
                "PERMANENT",
                dlqMessage.getMessageProperties()
                        .getHeaders()
                        .get(ReliabilityConstants.FAILURE_TYPE_HEADER)
        );

        assertEquals(
                "Unsupported email notification format",
                dlqMessage.getMessageProperties()
                        .getHeaders()
                        .get(ReliabilityConstants.FAILURE_REASON_HEADER)
        );
    }

    @Test
    void retryPublisherConfirmsMessageAndPreservesRetryCount()
            throws Exception {

        NotificationEvent event = new NotificationEvent(
                UUID.randomUUID(),
                "Retry publisher integration test",
                Instant.now()
        );

        retryPublisher.publishRetry(event, 1);

        Message retryMessage = rabbitTemplate.receive(
                ReliabilityConstants.EMAIL_RETRY_10S_QUEUE,
                2_000
        );

        assertNotNull(
                retryMessage,
                "Retry message should be in the 10-second queue"
        );

        assertEquals(
                1,
                retryMessage.getMessageProperties()
                        .getHeaders()
                        .get(ReliabilityConstants.EMAIL_RETRY_COUNT_HEADER)
        );
    }

    @Test
    void malformedJsonIsDeadLetteredByListenerConversionErrorHandler() {

        String correlationId = UUID.randomUUID().toString();

        MessageProperties properties = new MessageProperties();
        properties.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        properties.setCorrelationId(correlationId);

        byte[] originalBody =
                "{ definitely-not-valid-json".getBytes(StandardCharsets.UTF_8);

        Message malformed = new Message(originalBody, properties);

        rabbitTemplate.send(
                "",
                RabbitMQConstants.EMAIL_QUEUE,
                malformed
        );

        AtomicReference<Message> received = new AtomicReference<>();

        await().atMost(Duration.ofSeconds(15)).until(() -> {

            Message message =
                    rabbitTemplate.receive(ReliabilityConstants.EMAIL_DLQ);

            if (message == null) {
                return false;
            }

            if (correlationId.equals(
                    message.getMessageProperties().getCorrelationId())) {

                received.set(message);
                return true;
            }

            // Ignore messages belonging to other tests.
            return false;
        });

        Message dlqMessage = received.get();

        assertNotNull(dlqMessage);

        assertEquals(
                correlationId,
                dlqMessage.getMessageProperties().getCorrelationId()
        );

        assertArrayEquals(
                originalBody,
                dlqMessage.getBody(),
                "Original malformed JSON should be preserved in the DLQ"
        );
    }


    @Test
    void transientFailurePublishesRetryAndAcknowledgesOriginalMessage()
            throws Exception {

        UUID eventId = UUID.randomUUID();

        NotificationEvent event = new NotificationEvent(
                eventId,
                "[REPLAY-FAIL] simulate transient failure",
                Instant.now()
        );

        // Publish the original message to the real email queue.
        rabbitTemplate.convertAndSend(
                "",
                RabbitMQConstants.EMAIL_QUEUE,
                event
        );

        AtomicReference<Message> retryMessage =
                new AtomicReference<>();

        // The consumer should publish the retry to the 10-second queue.
        await()
                .pollInterval(Duration.ofMillis(200))
                .atMost(Duration.ofSeconds(10))
                .until(() -> {

                    Message received = rabbitTemplate.receive(
                            ReliabilityConstants.EMAIL_RETRY_10S_QUEUE
                    );

                    if (received != null) {
                        retryMessage.set(received);
                        return true;
                    }

                    return false;
                });

        Message received = retryMessage.get();

        assertNotNull(received);

        assertEquals(
                1,
                received.getMessageProperties()
                        .getHeaders()
                        .get(ReliabilityConstants.EMAIL_RETRY_COUNT_HEADER)
        );

        // Failed business processing must not leave an idempotency record.
        assertEquals(
                0,
                processedCount(eventId)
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

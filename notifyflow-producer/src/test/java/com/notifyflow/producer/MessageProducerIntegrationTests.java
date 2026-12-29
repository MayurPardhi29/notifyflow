package com.notifyflow.producer;

import com.notifyflow.common.constants.RabbitMQConstants;
import com.notifyflow.common.event.NotificationEvent;
import com.notifyflow.producer.config.ProducerIntegrationTestContainers;
import com.notifyflow.producer.service.MessageProducer;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class MessageProducerIntegrationTests
        extends ProducerIntegrationTestContainers {

    @Autowired
    private MessageProducer messageProducer;

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Test
    void validPublicationShouldReceiveBrokerConfirmation() throws Exception {

        NotificationEvent event = new NotificationEvent(
                UUID.randomUUID(),
                "Publisher confirm integration test",
                Instant.now()
        );

        MessageProducer.PublishResult result =
                messageProducer.publish(
                        event,
                        RabbitMQConstants.DIRECT_EXCHANGE,
                        RabbitMQConstants.USER_REGISTERED
                ).get(15, TimeUnit.SECONDS);

        assertNotNull(result);
        assertEquals(event.eventId(), result.eventId());
        assertEquals("CONFIRMED", result.status());
        assertTrue(result.successful());
        assertNotNull(result.correlationId());

        System.out.println("Publisher confirmation received: " + result);
    }

    @Test
    void unroutableMessageShouldBeReturned() throws Exception {

        NotificationEvent event = new NotificationEvent(
                UUID.randomUUID(),
                "Unroutable message integration test",
                Instant.now()
        );

        String invalidRoutingKey =
                "notifyflow.integration.nonexistent." + UUID.randomUUID();

        MessageProducer.PublishResult result =
                messageProducer.publish(
                        event,
                        RabbitMQConstants.DIRECT_EXCHANGE,
                        invalidRoutingKey
                ).get(15, TimeUnit.SECONDS);

        assertNotNull(result);
        assertEquals(event.eventId(), result.eventId());
        assertEquals("RETURNED", result.status());
        assertFalse(result.successful());

        assertNotNull(result.details());
        assertTrue(
                result.details().contains("Message was not routed"),
                "Expected an unroutable-message explanation"
        );

        System.out.println("Returned message detected: " + result);
    }

    @Test
    void publisherShouldRecoverAfterRabbitMqApplicationRestart()
            throws Exception {

        // Stop the RabbitMQ application without destroying its container.
        var stopResult = RABBITMQ.execInContainer(
                "rabbitmqctl",
                "stop_app"
        );

        assertEquals(
                0,
                stopResult.getExitCode(),
                "RabbitMQ application should stop successfully"
        );

        // Start RabbitMQ again.
        var startResult = RABBITMQ.execInContainer(
                "rabbitmqctl",
                "start_app"
        );

        assertEquals(
                0,
                startResult.getExitCode(),
                "RabbitMQ application should start successfully"
        );

        // Wait until RabbitMQ accepts AMQP connections again.
        waitForRabbitMq();

        NotificationEvent event = new NotificationEvent(
                UUID.randomUUID(),
                "Publisher recovery after RabbitMQ restart",
                Instant.now()
        );

        MessageProducer.PublishResult result =
                messageProducer.publish(
                        event,
                        RabbitMQConstants.DIRECT_EXCHANGE,
                        RabbitMQConstants.USER_REGISTERED
                ).get(20, TimeUnit.SECONDS);

        assertNotNull(result);
        assertEquals("CONFIRMED", result.status());
        assertTrue(result.successful());

        System.out.println("Publisher recovered successfully: " + result);
    }

    private void waitForRabbitMq() throws InterruptedException {

        long deadline = System.currentTimeMillis() + 30_000;

        while (System.currentTimeMillis() < deadline) {
            try {
                Integer messageCount = rabbitTemplate.execute(
                        channel -> channel.queueDeclarePassive(
                                RabbitMQConstants.EMAIL_QUEUE
                        ).getMessageCount()
                );

                if (messageCount != null) {
                    return;
                }

            } catch (Exception ignored) {
                // Broker may still be recovering.
            }

            Thread.sleep(500);
        }

        fail("RabbitMQ did not become available within 30 seconds");
    }
}
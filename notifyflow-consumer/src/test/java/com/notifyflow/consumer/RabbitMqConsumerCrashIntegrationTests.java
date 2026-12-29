
package com.notifyflow.consumer;

import com.notifyflow.consumer.config.IntegrationTestContainers;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;

import org.junit.jupiter.api.Test;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class RabbitMqConsumerCrashIntegrationTests
        extends IntegrationTestContainers {

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private RabbitAdmin rabbitAdmin;

    @Autowired
    private ConnectionFactory connectionFactory;

    @Test
    void unacknowledgedMessageIsRedeliveredAfterConsumerChannelCloses()
            throws Exception {

        String queueName =
                "notifyflow.crash.test." + UUID.randomUUID();

        String messageBody =
                "Message interrupted before acknowledgement";

        rabbitAdmin.declareQueue(
                new Queue(queueName, true, false, false)
        );

        com.rabbitmq.client.Connection firstConnection = null;
        Channel firstChannel = null;

        com.rabbitmq.client.Connection secondConnection = null;
        Channel secondChannel = null;

        try {
            // Publish a message to the dedicated test queue.
            MessageProperties properties = new MessageProperties();
            properties.setContentType(
                    MessageProperties.CONTENT_TYPE_TEXT_PLAIN
            );

            rabbitTemplate.send(
                    "",
                    queueName,
                    new Message(
                            messageBody.getBytes(StandardCharsets.UTF_8),
                            properties
                    )
            );

            // Obtain the underlying RabbitMQ Java client factory.
            // We need raw connections, not Spring's cached connections.
            CachingConnectionFactory cachingFactory =
                    (CachingConnectionFactory) connectionFactory;

            com.rabbitmq.client.ConnectionFactory nativeFactory =
                    cachingFactory.getRabbitConnectionFactory();

            // FIRST CONSUMER
            // Create a physically independent RabbitMQ connection.
            firstConnection =
                    nativeFactory.newConnection("crash-test-first");

            firstChannel = firstConnection.createChannel();

            GetResponse firstDelivery =
                    firstChannel.basicGet(queueName, false);

            assertNotNull(
                    firstDelivery,
                    "First consumer should receive the message"
            );

            assertFalse(
                    firstDelivery.getEnvelope().isRedeliver(),
                    "First delivery should not be marked as redelivered"
            );

            assertEquals(
                    messageBody,
                    new String(
                            firstDelivery.getBody(),
                            StandardCharsets.UTF_8
                    )
            );

            // SIMULATE CRASH BEFORE ACK
            // Physically close the raw channel.
            firstChannel.close();
            firstChannel = null;

            firstConnection.close();
            firstConnection = null;

            // SECOND CONSUMER
            // Use a completely separate RabbitMQ connection.
            secondConnection =
                    nativeFactory.newConnection("crash-test-second");

            secondChannel = secondConnection.createChannel();

            AtomicReference<GetResponse> redeliveredReference =
                    new AtomicReference<>();

            // RabbitMQ may need a short time to requeue the message.
            Channel finalSecondChannel = secondChannel;
            await()
                    .pollInterval(Duration.ofMillis(100))
                    .atMost(Duration.ofSeconds(10))
                    .until(() -> {

                        GetResponse response =
                                finalSecondChannel.basicGet(queueName, false);

                        if (response != null) {
                            redeliveredReference.set(response);
                            return true;
                        }

                        return false;
                    });

            GetResponse redeliveredMessage =
                    redeliveredReference.get();

            assertNotNull(
                    redeliveredMessage,
                    "RabbitMQ should redeliver the unacknowledged message"
            );

            assertTrue(
                    redeliveredMessage.getEnvelope().isRedeliver(),
                    "Redelivered message should have redeliver=true"
            );

            assertEquals(
                    messageBody,
                    new String(
                            redeliveredMessage.getBody(),
                            StandardCharsets.UTF_8
                    )
            );

            // Replacement consumer successfully processes and ACKs it.
            secondChannel.basicAck(
                    redeliveredMessage.getEnvelope().getDeliveryTag(),
                    false
            );

            assertNull(
                    secondChannel.basicGet(queueName, false),
                    "Acknowledged message should no longer be in the queue"
            );

        } finally {

            if (firstChannel != null && firstChannel.isOpen()) {
                firstChannel.close();
            }

            if (firstConnection != null && firstConnection.isOpen()) {
                firstConnection.close();
            }

            if (secondChannel != null && secondChannel.isOpen()) {
                secondChannel.close();
            }

            if (secondConnection != null && secondConnection.isOpen()) {
                secondConnection.close();
            }

            rabbitAdmin.deleteQueue(queueName);
        }
    }
}

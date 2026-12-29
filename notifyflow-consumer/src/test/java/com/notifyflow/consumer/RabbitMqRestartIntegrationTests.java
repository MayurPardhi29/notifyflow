
package com.notifyflow.consumer;

import com.notifyflow.consumer.config.IntegrationTestContainers;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;

import org.junit.jupiter.api.Test;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class RabbitMqRestartIntegrationTests
        extends IntegrationTestContainers {

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private RabbitAdmin rabbitAdmin;

    @Test
    void persistentMessageSurvivesRabbitMqApplicationRestart()
            throws Exception {

        String queueName =
                "notifyflow.restart.test." + UUID.randomUUID();

        String messageBody =
                "Persistent message survives RabbitMQ restart";

        Connection connection = null;
        Channel channel = null;

        try {
            // 1. Declare a durable queue.
            rabbitAdmin.declareQueue(
                    new Queue(queueName, true, false, false)
            );

            // 2. Publish a persistent message.
            MessageProperties properties = new MessageProperties();

            properties.setContentType(
                    MessageProperties.CONTENT_TYPE_TEXT_PLAIN
            );

            properties.setDeliveryMode(
                    MessageDeliveryMode.PERSISTENT
            );

            rabbitTemplate.send(
                    "",
                    queueName,
                    new Message(
                            messageBody.getBytes(StandardCharsets.UTF_8),
                            properties
                    )
            );

            // Verify the message is initially present.
            assertEquals(
                    1,
                    getQueueMessageCount(queueName)
            );

            // 3. Stop the RabbitMQ application.
            var stopResult = RABBITMQ.execInContainer(
                    "rabbitmqctl",
                    "stop_app"
            );

            assertEquals(
                    0,
                    stopResult.getExitCode(),
                    "RabbitMQ application should stop successfully: "
                            + stopResult.getStderr()
            );

            // 4. Start RabbitMQ again.
            var startResult = RABBITMQ.execInContainer(
                    "rabbitmqctl",
                    "start_app"
            );

            assertEquals(
                    0,
                    startResult.getExitCode(),
                    "RabbitMQ application should start successfully: "
                            + startResult.getStderr()
            );

            // 5. Wait until RabbitMQ accepts AMQP connections.
            ConnectionFactory nativeFactory =
                    new ConnectionFactory();

            nativeFactory.setHost(RABBITMQ.getHost());
            nativeFactory.setPort(RABBITMQ.getAmqpPort());
            nativeFactory.setUsername(
                    RABBITMQ.getAdminUsername()
            );
            nativeFactory.setPassword(
                    RABBITMQ.getAdminPassword()
            );
            nativeFactory.setVirtualHost("/");

            long deadline =
                    System.currentTimeMillis() + 30_000;

            Exception lastConnectionFailure = null;

            while (System.currentTimeMillis() < deadline) {
                try {
                    connection = nativeFactory.newConnection(
                            "restart-recovery-test"
                    );
                    break;

                } catch (Exception exception) {
                    lastConnectionFailure = exception;
                    Thread.sleep(250);
                }
            }

            assertNotNull(
                    connection,
                    "RabbitMQ did not accept connections after restart. "
                            + "Last error: " + lastConnectionFailure
            );

            // 6. Read the original message after broker restart.
            channel = connection.createChannel();

            GetResponse recoveredMessage =
                    channel.basicGet(queueName, false);

            assertNotNull(
                    recoveredMessage,
                    "Persistent message should survive RabbitMQ restart"
            );

            assertEquals(
                    messageBody,
                    new String(
                            recoveredMessage.getBody(),
                            StandardCharsets.UTF_8
                    )
            );

            // 7. Acknowledge the recovered message.
            channel.basicAck(
                    recoveredMessage.getEnvelope().getDeliveryTag(),
                    false
            );

            assertEquals(
                    0,
                    channel.queueDeclarePassive(queueName)
                            .getMessageCount(),
                    "Queue should be empty after acknowledgement"
            );

        } finally {

            if (channel != null && channel.isOpen()) {
                channel.close();
            }

            if (connection != null && connection.isOpen()) {
                connection.close();
            }

            rabbitAdmin.deleteQueue(queueName);
        }
    }

    private int getQueueMessageCount(String queueName) {

        return rabbitTemplate.execute(
                channel -> channel.queueDeclarePassive(queueName)
                        .getMessageCount()
        );
    }
}

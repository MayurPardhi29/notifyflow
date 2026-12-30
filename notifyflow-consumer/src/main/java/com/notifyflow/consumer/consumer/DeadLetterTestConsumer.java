package com.notifyflow.consumer.consumer;

import com.notifyflow.common.constants.RabbitMQConstants;
import com.notifyflow.common.event.NotificationEvent;
import com.notifyflow.consumer.listener.CorrelationMdc;

import com.rabbitmq.client.Channel;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
@Profile("test-hooks")
public class DeadLetterTestConsumer {

    private static final Logger log =
            LoggerFactory.getLogger(DeadLetterTestConsumer.class);

    @RabbitListener(
            queues = RabbitMQConstants.DEADLETTER_TEST_QUEUE,
            containerFactory = "idempotencyTestListenerFactory"
    )
    public void consume(
            NotificationEvent event,
            Channel channel,
            Message message
    ) {

        CorrelationMdc.withContext(event, message, () -> {

            long deliveryTag =
                    message.getMessageProperties().getDeliveryTag();

            log.warn("Received message for DLQ experiment");
            log.info("Event ID: {}", event.eventId());
            log.info("Message: {}", event.message());

            try {
                log.warn("Rejecting message: NACK with requeue=false");

                channel.basicNack(deliveryTag, false, false);

                log.warn("Message rejected. RabbitMQ should dead-letter it.");

            } catch (IOException exception) {
                throw new RuntimeException(
                        "Failed to reject message", exception
                );
            }
        });
    }
}
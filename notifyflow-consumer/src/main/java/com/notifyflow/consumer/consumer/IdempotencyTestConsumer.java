package com.notifyflow.consumer.consumer;

import com.notifyflow.common.constants.RabbitMQConstants;
import com.notifyflow.common.event.NotificationEvent;
import com.notifyflow.consumer.listener.CorrelationMdc;
import com.notifyflow.consumer.service.IdempotencyService;

import com.rabbitmq.client.Channel;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
@Profile("test-hooks")
public class IdempotencyTestConsumer {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyTestConsumer.class);

    private final IdempotencyService idempotencyService;

    private final AtomicBoolean firstDelivery = new AtomicBoolean(true);

    public IdempotencyTestConsumer(IdempotencyService idempotencyService) {
        this.idempotencyService = idempotencyService;
    }

    @RabbitListener(
            queues = RabbitMQConstants.IDEMPOTENCY_TEST_QUEUE,
            containerFactory = "idempotencyTestListenerFactory")
    public void consume(
            NotificationEvent event,
            Channel channel,
            Message message) throws IOException {

        CorrelationMdc.withContext(event, message, () -> {

            long deliveryTag = message.getMessageProperties().getDeliveryTag();

            boolean processed = idempotencyService.processOnce(
                    event,
                    "IDEMPOTENCY_TEST",
                    () -> {
                        log.info("First processing");
                        log.info("Message: {}", event.message());
                        log.info("Business operation completed.");
                    }
            );

            if (firstDelivery.compareAndSet(true, false)) {

                log.warn("Simulating failure before acknowledgment");
                log.warn("Sending NACK with requeue=true");

                try {
                    channel.basicNack(deliveryTag, false, true);
                } catch (IOException exception) {
                    throw new RuntimeException("Failed to NACK message", exception);
                }

                return;
            }

            if (!processed) {
                log.warn("Redelivery detected: duplicate skipped");
            }

            try {
                channel.basicAck(deliveryTag, false);
                log.info("Message acknowledged successfully");
            } catch (IOException exception) {
                throw new RuntimeException(
                        "Failed to ACK message", exception
                );
            }
        });
    }
}

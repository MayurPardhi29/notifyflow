
package com.notifyflow.consumer.listener;

import com.notifyflow.common.constants.RabbitMQConstants;
import com.notifyflow.common.constants.ReliabilityConstants;
import com.notifyflow.common.event.NotificationEvent;
import com.notifyflow.consumer.exception.PermanentMessageException;
import com.notifyflow.consumer.service.EmailRetryPublisher;
import com.notifyflow.consumer.service.IdempotencyService;

import com.rabbitmq.client.Channel;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
public class EmailConsumer {

    private static final Logger log =
            LoggerFactory.getLogger(EmailConsumer.class);

    private final IdempotencyService idempotencyService;
    private final EmailRetryPublisher retryPublisher;

    public EmailConsumer(
            IdempotencyService idempotencyService,
            EmailRetryPublisher retryPublisher
    ) {
        this.idempotencyService = idempotencyService;
        this.retryPublisher = retryPublisher;
    }

    @RabbitListener(
            queues = RabbitMQConstants.EMAIL_QUEUE,
            containerFactory = "emailRetryListenerFactory"
    )
    public void consume(
            NotificationEvent event,
            Message message,
            Channel channel
    ) {
        CorrelationMdc.withContext(
                event,
                message,
                () -> handleMessage(event, message, channel)
        );
    }

    private void handleMessage(
            NotificationEvent event,
            Message message,
            Channel channel
    ) {
        long deliveryTag =
                message.getMessageProperties().getDeliveryTag();

        try {
            idempotencyService.processOnce(
                    event,
                    "EMAIL",
                    () -> processEmail(event)
            );

            acknowledge(channel, deliveryTag);

        } catch (PermanentMessageException permanentFailure) {

            handlePermanentFailure(
                    event,
                    message,
                    channel,
                    deliveryTag,
                    permanentFailure
            );

        } catch (Exception transientFailure) {

            handleTransientFailure(
                    event,
                    message,
                    channel,
                    deliveryTag,
                    transientFailure
            );
        }
    }

    private void processEmail(NotificationEvent event) {

        if (event.message() == null || event.message().isBlank()) {
            throw new PermanentMessageException(
                    "Email message content is missing"
            );
        }

        if (event.message().startsWith("[PERMANENT-FAIL]")) {
            throw new PermanentMessageException(
                    "Unsupported email notification format"
            );
        }

        if (event.message().startsWith("[REPLAY-FAIL]")) {
            throw new IllegalStateException(
                    "Intentional transient failure for retry testing"
            );
        }

        System.out.println("Processing email notification");
        System.out.println("Message: " + event.message());
        System.out.println("Email notification processed successfully");
    }

    private void handlePermanentFailure(
            NotificationEvent event,
            Message message,
            Channel channel,
            long deliveryTag,
            PermanentMessageException failure
    ) {
        log.error(
                "PERMANENT EMAIL FAILURE | eventId={} | reason={}",
                event.eventId(),
                failure.getMessage()
        );

        try {
            retryPublisher.publishToFinalDlq(
                    event,
                    getRetryCount(message),
                    "PERMANENT",
                    failure.getMessage(),
                    message
            );

            acknowledge(channel, deliveryTag);

        } catch (Exception publishFailure) {

            log.error(
                    "PERMANENT FAILURE DLQ HANDOFF FAILED | eventId={} | error={}",
                    event.eventId(),
                    publishFailure.getMessage(),
                    publishFailure
            );

            rejectAndRequeue(channel, deliveryTag);
        }
    }

    private void handleTransientFailure(
            NotificationEvent event,
            Message message,
            Channel channel,
            long deliveryTag,
            Exception failure
    ) {
        int currentRetryCount = getRetryCount(message);
        int nextRetryCount = currentRetryCount + 1;

        log.error(
                "TRANSIENT EMAIL FAILURE | eventId={} | currentRetry={} | error={}",
                event.eventId(),
                currentRetryCount,
                failure.getMessage()
        );

        try {
            if (nextRetryCount <= ReliabilityConstants.MAX_EMAIL_RETRIES) {

                retryPublisher.publishRetry(
                        event,
                        nextRetryCount,
                        message
                );

            } else {

                retryPublisher.publishToFinalDlq(
                        event,
                        currentRetryCount,
                        "TRANSIENT_RETRIES_EXHAUSTED",
                        failure.getMessage(),
                        message
                );
            }

            acknowledge(channel, deliveryTag);

        } catch (Exception publishFailure) {

            log.error(
                    "EMAIL RETRY HANDOFF FAILED | eventId={} | error={}",
                    event.eventId(),
                    publishFailure.getMessage(),
                    publishFailure
            );

            rejectAndRequeue(channel, deliveryTag);
        }
    }

    private int getRetryCount(Message message) {
        Object value = message.getMessageProperties()
                .getHeaders()
                .get(ReliabilityConstants.EMAIL_RETRY_COUNT_HEADER);

        if (value instanceof Number number) {
            return number.intValue();
        }

        return 0;
    }

    private void acknowledge(Channel channel, long deliveryTag) {
        try {
            channel.basicAck(deliveryTag, false);
        } catch (IOException exception) {
            throw new IllegalStateException(
                    "Failed to ACK email message",
                    exception
            );
        }
    }

    private void rejectAndRequeue(Channel channel, long deliveryTag) {
        try {
            channel.basicNack(deliveryTag, false, true);
        } catch (IOException exception) {
            throw new IllegalStateException(
                    "Failed to NACK email message",
                    exception
            );
        }
    }
}

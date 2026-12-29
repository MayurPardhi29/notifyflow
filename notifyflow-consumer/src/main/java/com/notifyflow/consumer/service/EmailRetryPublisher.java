
package com.notifyflow.consumer.service;

import com.notifyflow.common.constants.RabbitMQConstants;
import com.notifyflow.common.constants.ReliabilityConstants;
import com.notifyflow.common.event.NotificationEvent;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
public class EmailRetryPublisher {

    private final RabbitTemplate rabbitTemplate;

    public EmailRetryPublisher(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    public void publishRetry(
            NotificationEvent event,
            int retryCount
    ) throws Exception {
        publishRetry(event, retryCount, null);
    }

    public void publishRetry(
            NotificationEvent event,
            int retryCount,
            Message sourceMessage
    ) throws Exception {

        String targetQueue = switch (retryCount) {
            case 1 -> ReliabilityConstants.EMAIL_RETRY_10S_QUEUE;
            case 2 -> ReliabilityConstants.EMAIL_RETRY_30S_QUEUE;
            case 3 -> ReliabilityConstants.EMAIL_RETRY_60S_QUEUE;
            default -> throw new IllegalArgumentException(
                    "Invalid email retry count: " + retryCount
            );
        };

        publishConfirmed(
                event,
                targetQueue,
                retryCount,
                null,
                null,
                sourceMessage
        );

        System.out.println(
                "EMAIL RETRY SCHEDULED | eventId=" + event.eventId()
                        + " | retry=" + retryCount
                        + " | queue=" + targetQueue
        );
    }

    public void publishToFinalDlq(
            NotificationEvent event,
            int retryCount,
            String failureType,
            String failureReason
    ) throws Exception {
        publishToFinalDlq(
                event,
                retryCount,
                failureType,
                failureReason,
                null
        );
    }

    public void publishToFinalDlq(
            NotificationEvent event,
            int retryCount,
            String failureType,
            String failureReason,
            Message sourceMessage
    ) throws Exception {

        publishConfirmed(
                event,
                ReliabilityConstants.EMAIL_DLQ,
                retryCount,
                failureType,
                failureReason,
                sourceMessage
        );

        System.out.println(
                "EMAIL SENT TO DLQ | eventId=" + event.eventId()
                        + " | type=" + failureType
                        + " | reason=" + failureReason
        );
    }

    private void publishConfirmed(
            NotificationEvent event,
            String targetQueue,
            int retryCount,
            String failureType,
            String failureReason,
            Message sourceMessage
    ) throws Exception {

        CorrelationData correlationData =
                new CorrelationData(UUID.randomUUID().toString());

        rabbitTemplate.convertAndSend(
                "",
                targetQueue,
                event,
                message -> {

                    MessageProperties properties =
                            message.getMessageProperties();

                    properties.setDeliveryMode(
                            MessageDeliveryMode.PERSISTENT
                    );

                    properties.setContentType(
                            MessageProperties.CONTENT_TYPE_JSON
                    );

                    properties.setHeader(
                            ReliabilityConstants.EMAIL_RETRY_COUNT_HEADER,
                            retryCount
                    );

                    // Preserve correlation and original correlation metadata.
                    if (sourceMessage != null) {

                        MessageProperties sourceProperties =
                                sourceMessage.getMessageProperties();

                        String correlationId =
                                sourceProperties.getCorrelationId();

                        if (correlationId != null) {
                            properties.setCorrelationId(correlationId);
                        }

                        Object originalCorrelationId =
                                sourceProperties.getHeaders().get(
                                        ReliabilityConstants
                                                .ORIGINAL_CORRELATION_ID_HEADER
                                );

                        if (originalCorrelationId != null) {
                            properties.setHeader(
                                    ReliabilityConstants
                                            .ORIGINAL_CORRELATION_ID_HEADER,
                                    originalCorrelationId
                            );
                        }
                    }

                    // Application-published DLQ messages need an origin marker.
                    if (ReliabilityConstants.EMAIL_DLQ.equals(targetQueue)) {
                        properties.setHeader(
                                ReliabilityConstants.ORIGINAL_QUEUE_HEADER,
                                RabbitMQConstants.EMAIL_QUEUE
                        );
                    }

                    if (failureType != null) {
                        properties.setHeader(
                                ReliabilityConstants.FAILURE_TYPE_HEADER,
                                failureType
                        );
                    }

                    if (failureReason != null) {
                        String safeReason =
                                failureReason.length() > 500
                                        ? failureReason.substring(0, 500)
                                        : failureReason;

                        properties.setHeader(
                                ReliabilityConstants.FAILURE_REASON_HEADER,
                                safeReason
                        );
                    }

                    return message;
                },
                correlationData
        );

        CorrelationData.Confirm confirm =
                correlationData.getFuture().get(10, TimeUnit.SECONDS);

        if (correlationData.getReturned() != null) {
            throw new IllegalStateException(
                    "Message returned as unroutable: "
                            + correlationData.getReturned()
            );
        }

        if (!confirm.ack()) {
            throw new IllegalStateException(
                    "RabbitMQ NACK: " + confirm.reason()
            );
        }
    }
}

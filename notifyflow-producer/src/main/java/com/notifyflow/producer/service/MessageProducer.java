
package com.notifyflow.producer.service;

import com.notifyflow.common.event.NotificationEvent;
import com.notifyflow.producer.metrics.NotifyFlowMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
public class MessageProducer {

    private static final Logger log =
            LoggerFactory.getLogger(MessageProducer.class);

    private final RabbitTemplate rabbitTemplate;
    private final NotifyFlowMetrics metrics;

    public MessageProducer(
            RabbitTemplate rabbitTemplate,
            NotifyFlowMetrics metrics
    ) {
        this.rabbitTemplate = rabbitTemplate;
        this.metrics = metrics;
    }

    public CompletableFuture<PublishResult> publish(
            String exchange,
            String routingKey,
            String message
    ) {
        NotificationEvent event = new NotificationEvent(
                UUID.randomUUID(),
                message,
                Instant.now()
        );

        return publish(event, exchange, routingKey);
    }

    public CompletableFuture<PublishResult> publish(
            NotificationEvent event,
            String exchange,
            String routingKey
    ) {
        // Generate a unique ID for tracing this publication.
        String correlationId = UUID.randomUUID().toString();

        // Reuse correlation ID for RabbitMQ publisher confirms.
        CorrelationData correlationData =
                new CorrelationData(correlationId);

        log.info(
                "event=publishing eventId={} correlationId={} exchange={} routingKey={}",
                event.eventId(),
                correlationId,
                exchange,
                routingKey
        );

        rabbitTemplate.convertAndSend(
                exchange,
                routingKey,
                event,
                message -> {
                    message.getMessageProperties()
                            .setDeliveryMode(MessageDeliveryMode.PERSISTENT);

                    // Attach tracing metadata to the AMQP message.
                    message.getMessageProperties()
                            .setCorrelationId(correlationId);

                    return message;
                },
                correlationData
        );

        return correlationData.getFuture().thenApply(confirm -> {

            ReturnedMessage returned = correlationData.getReturned();

            if (returned != null) {

                metrics.recordReturned(exchange, routingKey);

                log.warn(
                        "event=message_returned eventId={} correlationId={} reason={}",
                        event.eventId(),
                        correlationId,
                        returned.getReplyText()
                );

                return new PublishResult(
                        event.eventId(),
                        correlationId,
                        "RETURNED",
                        false,
                        "Message was not routed to a queue: "
                                + returned.getReplyText()
                );
            }

            if (confirm.ack()) {

                metrics.recordPublished(exchange, routingKey);

                log.info(
                        "event=message_confirmed eventId={} correlationId={}",
                        event.eventId(),
                        correlationId
                );

                return new PublishResult(
                        event.eventId(),
                        correlationId,
                        "CONFIRMED",
                        true,
                        "RabbitMQ acknowledged the message"
                );
            }

            metrics.recordNacked(exchange, routingKey);

            log.error(
                    "event=message_nacked eventId={} correlationId={} reason={}",
                    event.eventId(),
                    correlationId,
                    confirm.reason()
            );

            return new PublishResult(
                    event.eventId(),
                    correlationId,
                    "NACK",
                    false,
                    confirm.reason()
            );
        });
    }

    public record PublishResult(
            UUID eventId,
            String correlationId,
            String status,
            boolean successful,
            String details
    ) {}
}

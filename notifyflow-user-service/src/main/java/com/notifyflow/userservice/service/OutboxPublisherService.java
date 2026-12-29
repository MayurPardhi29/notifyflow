
package com.notifyflow.userservice.service;

import com.notifyflow.userservice.entity.OutboxEvent;
import com.notifyflow.userservice.metrics.OutboxMetrics;
import com.notifyflow.userservice.repository.OutboxEventRepository;

import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
public class OutboxPublisherService {

    private final OutboxEventRepository outboxRepository;
    private final RabbitTemplate rabbitTemplate;
    private final OutboxClaimService claimService;
    private final OutboxMetrics outboxMetrics;

    public OutboxPublisherService(
            OutboxEventRepository outboxRepository,
            RabbitTemplate rabbitTemplate,
            OutboxClaimService claimService,
            OutboxMetrics outboxMetrics
    ) {
        this.outboxRepository = outboxRepository;
        this.rabbitTemplate = rabbitTemplate;
        this.claimService = claimService;
        this.outboxMetrics = outboxMetrics;
    }

    @Scheduled(fixedDelay = 3000)
    public void publishPendingEvents() {

        List<OutboxEvent> events = claimService.claimBatch();

        for (OutboxEvent event : events) {
            publishEvent(event);
        }
    }

    private void publishEvent(OutboxEvent event) {

        try {
            CorrelationData correlationData =
                    new CorrelationData(UUID.randomUUID().toString());

            MessagePostProcessor messagePostProcessor = message -> {

                message.getMessageProperties()
                        .setDeliveryMode(MessageDeliveryMode.PERSISTENT);

                message.getMessageProperties()
                        .setContentType(MessageProperties.CONTENT_TYPE_JSON);

                return message;
            };

            rabbitTemplate.convertAndSend(
                    event.getExchangeName(),
                    event.getRoutingKey(),
                    event.getPayload(),
                    messagePostProcessor,
                    correlationData
            );

            CorrelationData.Confirm confirm =
                    correlationData.getFuture().get(10, TimeUnit.SECONDS);

            if (correlationData.getReturned() != null) {
                throw new IllegalStateException(
                        "Message returned as unroutable"
                );
            }

            if (!confirm.ack()) {
                throw new IllegalStateException(
                        "RabbitMQ NACK: " + confirm.reason()
                );
            }

            event.markPublished();
            outboxMetrics.recordPublished();

            System.out.println(
                    "OUTBOX PUBLISHED | eventId=" + event.getId()
            );

        } catch (Exception exception) {

            event.recordFailure(exception.getMessage());
            outboxMetrics.recordPublishFailure();

            System.err.println(
                    "OUTBOX PUBLISH FAILED | eventId=" + event.getId()
                            + " | retry=" + event.getRetryCount()
                            + " | error=" + exception.getMessage()
            );
        }

        outboxRepository.save(event);
    }
}

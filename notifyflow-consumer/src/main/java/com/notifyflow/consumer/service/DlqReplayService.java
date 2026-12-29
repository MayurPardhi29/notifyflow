
package com.notifyflow.consumer.service;

import com.notifyflow.common.constants.RabbitMQConstants;
import com.notifyflow.common.constants.ReliabilityConstants;
import com.notifyflow.consumer.dto.ReplayResponse;
import com.notifyflow.consumer.entity.DlqReplayAudit;
import com.notifyflow.consumer.entity.ReplayStatus;
import com.notifyflow.consumer.repository.DlqReplayAuditRepository;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;
import com.rabbitmq.client.ReturnListener;

import org.springframework.amqp.AmqpException;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

@Service
public class DlqReplayService {

    private final RabbitTemplate rabbitTemplate;
    private final ObjectMapper objectMapper;
    private final DlqReplayAuditRepository auditRepository;
    private final ReplayAttemptService replayAttemptService;

    private static final Map<String, String> DLQ_TO_MAIN_QUEUE =
            Map.of(
                    ReliabilityConstants.EMAIL_DLQ,
                    RabbitMQConstants.EMAIL_QUEUE,

                    ReliabilityConstants.INAPP_DLQ,
                    RabbitMQConstants.INAPP_QUEUE,

                    ReliabilityConstants.AUDIT_DLQ,
                    RabbitMQConstants.AUDIT_QUEUE,

                    ReliabilityConstants.USER_EVENTS_DLQ,
                    RabbitMQConstants.USER_EVENTS_QUEUE,

                    ReliabilityConstants.NOTIFICATION_EVENTS_DLQ,
                    RabbitMQConstants.NOTIFICATION_EVENTS_QUEUE,

                    ReliabilityConstants.ALL_EVENTS_DLQ,
                    RabbitMQConstants.ALL_EVENTS_QUEUE
            );

    public DlqReplayService(
            RabbitTemplate rabbitTemplate,
            ObjectMapper objectMapper,
            DlqReplayAuditRepository auditRepository,
            ReplayAttemptService replayAttemptService
    ) {
        this.rabbitTemplate = rabbitTemplate;
        this.objectMapper = objectMapper;
        this.auditRepository = auditRepository;
        this.replayAttemptService = replayAttemptService;
    }

    public ReplayResponse replay(String sourceQueue) {

        String targetQueue = DLQ_TO_MAIN_QUEUE.get(sourceQueue);

        if (targetQueue == null) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Unsupported DLQ: " + sourceQueue
            );
        }

        try {

            return rabbitTemplate.execute(channel -> {

                GetResponse original =
                        channel.basicGet(sourceQueue, false);

                if (original == null) {
                    throw new ResponseStatusException(
                            HttpStatus.NOT_FOUND,
                            "No messages available in " + sourceQueue
                    );
                }

                long deliveryTag =
                        original.getEnvelope().getDeliveryTag();

                boolean settled = false;

                UUID eventId = null;
                String originalCorrelationId = null;
                String replayCorrelationId = null;
                int replayCount = 0;

                try {

                    // 1. Read original message.
                    byte[] body = original.getBody();

                    AMQP.BasicProperties originalProperties =
                            original.getProps();

                    JsonNode eventJson =
                            objectMapper.readTree(body);

                    eventId = UUID.fromString(
                            eventJson.path("eventId").asText()
                    );

                    Map<String, Object> headers =
                            originalProperties.getHeaders() == null
                                    ? new HashMap<>()
                                    : new HashMap<>(
                                    originalProperties.getHeaders()
                            );

                    // 2. Validate message origin.
                    validateDeathHistory(
                            headers,
                            targetQueue
                    );

                    // 3. Preserve original correlation ID.
                    String currentCorrelationId =
                            originalProperties.getCorrelationId();

                    Object previousOriginalCorrelationId =
                            headers.get(
                                    ReliabilityConstants
                                            .ORIGINAL_CORRELATION_ID_HEADER
                            );

                    originalCorrelationId =
                            previousOriginalCorrelationId != null
                                    ? previousOriginalCorrelationId.toString()
                                    : currentCorrelationId;

                    // 4. Consume a durable replay attempt from PostgreSQL.
                    ReplayAttemptService.ReplayAttempt attempt =
                            replayAttemptService.consumeAttempt(
                                    eventId,
                                    sourceQueue,
                                    ReliabilityConstants.MAX_REPLAY_ATTEMPTS
                            );

                    // 5. Enforce maximum replay attempts.
                    if (!attempt.allowed()) {

                        replayCount = attempt.count();

                        saveAudit(
                                eventId,
                                sourceQueue,
                                targetQueue,
                                originalCorrelationId,
                                null,
                                replayCount,
                                ReplayStatus.MAX_REPLAY_ATTEMPTS,
                                "Replay limit reached. Message remains in DLQ."
                        );

                        channel.basicNack(deliveryTag, false, true);
                        settled = true;

                        return new ReplayResponse(
                                eventId,
                                originalCorrelationId,
                                null,
                                replayCount,
                                "MAX_REPLAY_ATTEMPTS",
                                "Replay limit reached. Message remains in DLQ."
                        );
                    }

                    // 6. Use PostgreSQL-authoritative replay count.
                    replayCount = attempt.count();

                    // 7. Generate a new correlation ID.
                    replayCorrelationId =
                            UUID.randomUUID().toString();

                    headers.put(
                            ReliabilityConstants.REPLAY_COUNT_HEADER,
                            replayCount
                    );

                    headers.put(
                            ReliabilityConstants.ORIGINAL_CORRELATION_ID_HEADER,
                            originalCorrelationId
                    );

                    // 8. Build replay message properties.
                    AMQP.BasicProperties replayProperties =
                            new AMQP.BasicProperties.Builder()
                                    .contentType(
                                            originalProperties.getContentType()
                                    )
                                    .contentEncoding(
                                            originalProperties.getContentEncoding()
                                    )
                                    .headers(headers)
                                    .deliveryMode(2)
                                    .priority(
                                            originalProperties.getPriority()
                                    )
                                    .correlationId(replayCorrelationId)
                                    .messageId(
                                            originalProperties.getMessageId()
                                    )
                                    .timestamp(
                                            originalProperties.getTimestamp()
                                    )
                                    .type(originalProperties.getType())
                                    .appId(originalProperties.getAppId())
                                    .build();

                    // 9. Configure publisher return handling.
                    AtomicReference<String> returnedMessage =
                            new AtomicReference<>();

                    ReturnListener returnListener =
                            (replyCode, replyText, exchange, routingKey,
                             properties, returnedBody) ->
                                    returnedMessage.set(
                                            "Reply code: " + replyCode
                                                    + ", reason: " + replyText
                                                    + ", queue: " + routingKey
                                    );

                    channel.addReturnListener(returnListener);

                    try {

                        // Publish to the original main queue.
                        channel.basicPublish(
                                "",
                                targetQueue,
                                true,
                                replayProperties,
                                body
                        );

                        // Wait for RabbitMQ publisher confirmation.
                        channel.waitForConfirmsOrDie(10_000);

                    } finally {
                        channel.removeReturnListener(returnListener);
                    }

                    // 10. Handle an unroutable replay.
                    if (returnedMessage.get() != null) {

                        saveAudit(
                                eventId,
                                sourceQueue,
                                targetQueue,
                                originalCorrelationId,
                                replayCorrelationId,
                                replayCount,
                                ReplayStatus.UNROUTABLE,
                                returnedMessage.get()
                        );

                        channel.basicNack(
                                deliveryTag,
                                false,
                                true
                        );

                        settled = true;

                        return new ReplayResponse(
                                eventId,
                                originalCorrelationId,
                                replayCorrelationId,
                                replayCount,
                                "UNROUTABLE",
                                "Replay was returned. Original remains in DLQ. "
                                        + returnedMessage.get()
                        );
                    }

                    // 11. Save successful replay audit.
                    saveAudit(
                            eventId,
                            sourceQueue,
                            targetQueue,
                            originalCorrelationId,
                            replayCorrelationId,
                            replayCount,
                            ReplayStatus.REPLAYED,
                            null
                    );

                    // 12. ACK original only after confirmed publication.
                    channel.basicAck(deliveryTag, false);
                    settled = true;

                    return new ReplayResponse(
                            eventId,
                            originalCorrelationId,
                            replayCorrelationId,
                            replayCount,
                            "REPLAYED",
                            "Published to " + targetQueue
                                    + " and confirmed by RabbitMQ."
                    );

                } catch (Exception exception) {

                    // Requeue original if it has not already been settled.
                    if (!settled) {
                        try {
                            channel.basicNack(
                                    deliveryTag,
                                    false,
                                    true
                            );

                            settled = true;

                        } catch (IOException nackException) {
                            exception.addSuppressed(nackException);
                        }
                    }

                    // Record failed replay when event details are available.
                    if (eventId != null) {
                        try {
                            saveAudit(
                                    eventId,
                                    sourceQueue,
                                    targetQueue,
                                    originalCorrelationId,
                                    replayCorrelationId,
                                    replayCount,
                                    ReplayStatus.FAILED,
                                    exception.getMessage()
                            );

                        } catch (Exception auditException) {
                            exception.addSuppressed(auditException);
                        }
                    }

                    if (exception instanceof ResponseStatusException statusException) {
                        throw statusException;
                    }

                    throw new IllegalStateException(
                            "DLQ replay failed. Original message was not acknowledged.",
                            exception
                    );
                }
            });

        } catch (AmqpException exception) {

            // RabbitTemplate wraps exceptions thrown inside its callback.
            // Restore HTTP exceptions for the controller.
            Throwable cause = exception;

            while (cause != null) {

                if (cause instanceof ResponseStatusException statusException) {
                    throw statusException;
                }

                cause = cause.getCause();
            }

            throw exception;
        }
    }

    private void validateDeathHistory(
            Map<String, Object> headers,
            String expectedQueue
    ) {

        // Application-published DLQ messages carry explicit origin metadata.
        Object originalQueue = headers.get(
                ReliabilityConstants.ORIGINAL_QUEUE_HEADER
        );

        boolean validApplicationOrigin =
                expectedQueue.equals(String.valueOf(originalQueue));

        // Broker-dead-lettered messages carry x-death metadata.
        Object deathHeader = headers.get("x-death");

        boolean validBrokerHistory = false;

        if (deathHeader instanceof List<?> deathEntries) {

            validBrokerHistory = deathEntries.stream()
                    .filter(Map.class::isInstance)
                    .map(entry -> (Map<?, ?>) entry)
                    .anyMatch(entry ->
                            expectedQueue.equals(
                                    String.valueOf(entry.get("queue"))
                            )
                    );
        }

        if (!validApplicationOrigin && !validBrokerHistory) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Message does not contain valid dead-letter history"
            );
        }
    }

    private void saveAudit(
            UUID eventId,
            String sourceQueue,
            String targetQueue,
            String originalCorrelationId,
            String replayCorrelationId,
            int replayCount,
            ReplayStatus status,
            String failureReason
    ) {

        if (failureReason != null && failureReason.length() > 2000) {
            failureReason = failureReason.substring(0, 2000);
        }

        DlqReplayAudit audit = new DlqReplayAudit(
                eventId,
                sourceQueue,
                targetQueue,
                originalCorrelationId,
                replayCorrelationId,
                replayCount,
                status,
                failureReason
        );

        auditRepository.saveAndFlush(audit);
    }
}

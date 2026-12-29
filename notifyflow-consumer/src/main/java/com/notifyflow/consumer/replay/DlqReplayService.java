//
//package com.notifyflow.consumer.replay;
//
//import com.notifyflow.common.constants.RabbitMQConstants;
//import com.notifyflow.common.constants.ReliabilityConstants;
//import com.rabbitmq.client.AMQP;
//import com.rabbitmq.client.Channel;
//import com.rabbitmq.client.GetResponse;
//import com.rabbitmq.client.ReturnListener;
//import org.springframework.amqp.rabbit.core.RabbitTemplate;
//import org.springframework.http.HttpStatus;
//import org.springframework.stereotype.Service;
//import org.springframework.web.server.ResponseStatusException;
//import tools.jackson.databind.JsonNode;
//import tools.jackson.databind.ObjectMapper;
//
//import java.io.IOException;
//import java.util.HashMap;
//import java.util.List;
//import java.util.Map;
//import java.util.UUID;
//import java.util.concurrent.atomic.AtomicReference;
//
//@Service
//public class DlqReplayService {
//
//    private final RabbitTemplate rabbitTemplate;
//    private final ObjectMapper objectMapper;
//
//    private static final Map<String, String> DLQ_TO_MAIN_QUEUE =
//            Map.of(
//                    ReliabilityConstants.EMAIL_DLQ,
//                    RabbitMQConstants.EMAIL_QUEUE,
//
//                    ReliabilityConstants.INAPP_DLQ,
//                    RabbitMQConstants.INAPP_QUEUE,
//
//                    ReliabilityConstants.AUDIT_DLQ,
//                    RabbitMQConstants.AUDIT_QUEUE,
//
//                    ReliabilityConstants.USER_EVENTS_DLQ,
//                    RabbitMQConstants.USER_EVENTS_QUEUE,
//
//                    ReliabilityConstants.NOTIFICATION_EVENTS_DLQ,
//                    RabbitMQConstants.NOTIFICATION_EVENTS_QUEUE,
//
//                    ReliabilityConstants.ALL_EVENTS_DLQ,
//                    RabbitMQConstants.ALL_EVENTS_QUEUE
//            );
//
//    public DlqReplayService(
//            RabbitTemplate rabbitTemplate,
//            ObjectMapper objectMapper
//    ) {
//        this.rabbitTemplate = rabbitTemplate;
//        this.objectMapper = objectMapper;
//    }
//
//    public ReplayResponse replay(String sourceQueue) {
//
//        String targetQueue = DLQ_TO_MAIN_QUEUE.get(sourceQueue);
//
//        if (targetQueue == null) {
//            throw new ResponseStatusException(
//                    HttpStatus.BAD_REQUEST,
//                    "Unsupported DLQ: " + sourceQueue
//            );
//        }
//
//        return rabbitTemplate.execute(channel -> {
//
//            GetResponse original = channel.basicGet(sourceQueue, false);
//
//            if (original == null) {
//                throw new ResponseStatusException(
//                        HttpStatus.NOT_FOUND,
//                        "No messages available in " + sourceQueue
//                );
//            }
//
//            long deliveryTag =
//                    original.getEnvelope().getDeliveryTag();
//
//            boolean acknowledged = false;
//
//            try {
//                byte[] body = original.getBody();
//
//                AMQP.BasicProperties originalProperties =
//                        original.getProps();
//
//                JsonNode eventJson = objectMapper.readTree(body);
//
//                UUID eventId = UUID.fromString(
//                        eventJson.path("eventId").asText()
//                );
//
//                Map<String, Object> headers =
//                        originalProperties.getHeaders() == null
//                                ? new HashMap<>()
//                                : new HashMap<>(
//                                originalProperties.getHeaders()
//                        );
//
//                validateDeathHistory(
//                        headers,
//                        targetQueue
//                );
//
//                int previousReplayCount = 0;
//
//                Object countHeader = headers.get(
//                        ReliabilityConstants.REPLAY_COUNT_HEADER
//                );
//
//                if (countHeader instanceof Number number) {
//                    previousReplayCount = number.intValue();
//                }
//
//                String currentCorrelationId =
//                        originalProperties.getCorrelationId();
//
//                Object previousOriginalCorrelationId = headers.get(
//                        ReliabilityConstants.ORIGINAL_CORRELATION_ID_HEADER
//                );
//
//                String originalCorrelationId =
//                        previousOriginalCorrelationId != null
//                                ? previousOriginalCorrelationId.toString()
//                                : currentCorrelationId;
//
//                if (previousReplayCount >=
//                        ReliabilityConstants.MAX_REPLAY_ATTEMPTS) {
//
//                    channel.basicNack(deliveryTag, false, true);
//
//                    return new ReplayResponse(
//                            eventId,
//                            originalCorrelationId,
//                            null,
//                            previousReplayCount,
//                            "MAX_REPLAY_ATTEMPTS",
//                            "Replay limit reached. Message remains in DLQ."
//                    );
//                }
//
//                int replayCount = previousReplayCount + 1;
//
//                String replayCorrelationId =
//                        UUID.randomUUID().toString();
//
//                headers.put(
//                        ReliabilityConstants.REPLAY_COUNT_HEADER,
//                        replayCount
//                );
//
//                headers.put(
//                        ReliabilityConstants.ORIGINAL_CORRELATION_ID_HEADER,
//                        originalCorrelationId
//                );
//
//                AMQP.BasicProperties replayProperties =
//                        new AMQP.BasicProperties.Builder()
//                                .contentType(originalProperties.getContentType())
//                                .contentEncoding(originalProperties.getContentEncoding())
//                                .headers(headers)
//                                .deliveryMode(2)
//                                .priority(originalProperties.getPriority())
//                                .correlationId(replayCorrelationId)
//                                .messageId(originalProperties.getMessageId())
//                                .timestamp(originalProperties.getTimestamp())
//                                .type(originalProperties.getType())
//                                .appId(originalProperties.getAppId())
//                                .build();
//
//                AtomicReference<String> returnedMessage =
//                        new AtomicReference<>();
//
//                ReturnListener returnListener =
//                        (replyCode, replyText, exchange, routingKey,
//                         properties, returnedBody) ->
//                                returnedMessage.set(
//                                        "Reply code: " + replyCode
//                                                + ", reason: " + replyText
//                                                + ", queue: " + routingKey
//                                );
//
//                channel.addReturnListener(returnListener);
//
//                try {
//                    // Default exchange routes directly to the named queue.
//                    channel.basicPublish(
//                            "",
//                            targetQueue,
//                            true,
//                            replayProperties,
//                            body
//                    );
//
//                    // Wait for broker confirmation.
//                    channel.waitForConfirmsOrDie(10_000);
//
//                } finally {
//                    channel.removeReturnListener(returnListener);
//                }
//
//                if (returnedMessage.get() != null) {
//                    channel.basicNack(deliveryTag, false, true);
//
//                    return new ReplayResponse(
//                            eventId,
//                            originalCorrelationId,
//                            replayCorrelationId,
//                            replayCount,
//                            "UNROUTABLE",
//                            "Replay was returned. Original remains in DLQ. "
//                                    + returnedMessage.get()
//                    );
//                }
//
//                // Acknowledge the original only after confirmed publication.
//                channel.basicAck(deliveryTag, false);
//                acknowledged = true;
//
//                return new ReplayResponse(
//                        eventId,
//                        originalCorrelationId,
//                        replayCorrelationId,
//                        replayCount,
//                        "REPLAYED",
//                        "Published to " + targetQueue
//                                + " and confirmed by RabbitMQ."
//                );
//
//            } catch (Exception exception) {
//
//                if (!acknowledged) {
//                    try {
//                        channel.basicNack(deliveryTag, false, true);
//                    } catch (IOException nackException) {
//                        exception.addSuppressed(nackException);
//                    }
//                }
//
//                if (exception instanceof ResponseStatusException statusException) {
//                    throw statusException;
//                }
//
//                throw new IllegalStateException(
//                        "DLQ replay failed. Original message was not acknowledged.",
//                        exception
//                );
//            }
//        });
//    }
//
//    private void validateDeathHistory(
//            Map<String, Object> headers,
//            String expectedQueue
//    ) {
//        Object deathHeader = headers.get("x-death");
//
//        if (!(deathHeader instanceof List<?> deathEntries)) {
//            throw new ResponseStatusException(
//                    HttpStatus.BAD_REQUEST,
//                    "Message does not contain valid x-death history"
//            );
//        }
//
//        boolean matchingDeathEntry = deathEntries.stream()
//                .filter(Map.class::isInstance)
//                .map(entry -> (Map<?, ?>) entry)
//                .anyMatch(entry ->
//                        expectedQueue.equals(
//                                String.valueOf(entry.get("queue"))
//                        )
//                );
//
//        if (!matchingDeathEntry) {
//            throw new ResponseStatusException(
//                    HttpStatus.BAD_REQUEST,
//                    "Message history does not match the expected original queue"
//            );
//        }
//    }
//}

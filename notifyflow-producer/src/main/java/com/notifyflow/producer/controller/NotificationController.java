
package com.notifyflow.producer.controller;

import com.notifyflow.common.constants.RabbitMQConstants;
import com.notifyflow.common.event.NotificationEvent;
import com.notifyflow.producer.dto.IdempotencyTestRequest;
import com.notifyflow.producer.dto.NotificationRequest;
import com.notifyflow.producer.service.MessageProducer;

import jakarta.validation.Valid;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/api/notifications")
public class NotificationController {

    private final MessageProducer messageProducer;

    public NotificationController(MessageProducer messageProducer) {
        this.messageProducer = messageProducer;
    }

    // Direct Exchange
    @PostMapping("/direct")
    public CompletableFuture<ResponseEntity<MessageProducer.PublishResult>> publishDirect(
            @Valid @RequestBody NotificationRequest request
    ) {
        return messageProducer.publish(
                RabbitMQConstants.DIRECT_EXCHANGE,
                request.routingKey(),
                request.message()
        ).thenApply(this::toResponse);
    }

    // Fanout Exchange
    @PostMapping("/fanout")
    public CompletableFuture<ResponseEntity<MessageProducer.PublishResult>> publishFanout(
            @Valid @RequestBody NotificationRequest request
    ) {
        return messageProducer.publish(
                RabbitMQConstants.FANOUT_EXCHANGE,
                "",
                request.message()
        ).thenApply(this::toResponse);
    }

    // Topic Exchange
    @PostMapping("/topic")
    public CompletableFuture<ResponseEntity<MessageProducer.PublishResult>> publishTopic(
            @Valid @RequestBody NotificationRequest request
    ) {
        return messageProducer.publish(
                RabbitMQConstants.TOPIC_EXCHANGE,
                request.routingKey(),
                request.message()
        ).thenApply(this::toResponse);
    }

    // Health Check
    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("Producer is running");
    }

    // Common response handler
    private ResponseEntity<MessageProducer.PublishResult> toResponse(
            MessageProducer.PublishResult result
    ) {
        HttpStatus status = result.successful()
                ? HttpStatus.ACCEPTED
                : HttpStatus.BAD_GATEWAY;

        return ResponseEntity.status(status).body(result);
    }

    @PostMapping("/idempotency-test")
    public CompletableFuture<ResponseEntity<MessageProducer.PublishResult>>
    testIdempotency(
            @Valid @RequestBody IdempotencyTestRequest request
    ) {

        NotificationEvent event = new NotificationEvent(
                request.eventId(),
                request.message(),
                Instant.now()
        );

        return messageProducer.publish(
                event,
                RabbitMQConstants.DIRECT_EXCHANGE,
                RabbitMQConstants.IDEMPOTENCY_TEST_ROUTING_KEY
        ).thenApply(result -> {
            if (result.successful()) {
                return ResponseEntity.accepted().body(result);
            }

            return ResponseEntity.status(502).body(result);
        });
    }
}

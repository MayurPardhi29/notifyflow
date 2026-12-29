
package com.notifyflow.consumer.listener;

import com.notifyflow.common.constants.RabbitMQConstants;
import com.notifyflow.common.event.NotificationEvent;
import com.notifyflow.consumer.service.IdempotencyService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

@Component
public class AuditConsumer {

    private static final Logger log =
            LoggerFactory.getLogger(AuditConsumer.class);

    private final IdempotencyService idempotencyService;

    public AuditConsumer(IdempotencyService idempotencyService) {
        this.idempotencyService = idempotencyService;
    }

    @RabbitListener(queues = RabbitMQConstants.AUDIT_QUEUE)
    public void consume(NotificationEvent event, Message message) {

        CorrelationMdc.withContext(event, message, () ->
                idempotencyService.processOnce(event, "AUDIT", () -> {
                    log.info("Processing audit event");
                    log.info("Message: {}", event.message());
                    log.info("Created At: {}", event.createdAt());
                    log.info("Recording audit event...");
                })
        );
    }
}

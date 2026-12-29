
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
public class InAppConsumer {

    private static final Logger log =
            LoggerFactory.getLogger(InAppConsumer.class);

    private final IdempotencyService idempotencyService;

    public InAppConsumer(IdempotencyService idempotencyService) {
        this.idempotencyService = idempotencyService;
    }

    @RabbitListener(queues = RabbitMQConstants.INAPP_QUEUE)
    public void consume(NotificationEvent event, Message message) {

        CorrelationMdc.withContext(event, message, () ->
                idempotencyService.processOnce(event, "INAPP", () -> {
                    log.info("Processing in-app notification");
                    log.info("Message: {}", event.message());
                    log.info("Created At: {}", event.createdAt());
                })
        );
    }
}

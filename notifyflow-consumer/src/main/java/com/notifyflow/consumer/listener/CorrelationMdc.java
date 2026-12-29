package com.notifyflow.consumer.listener;

import com.notifyflow.common.event.NotificationEvent;
import org.slf4j.MDC;
import org.springframework.amqp.core.Message;

public final class CorrelationMdc {

    private CorrelationMdc() {
    }

    public static void withContext(
            NotificationEvent event,
            Message message,
            Runnable action
    ) {
        String correlationId =
                message.getMessageProperties().getCorrelationId();

        try {
            if (correlationId != null && !correlationId.isBlank()) {
                MDC.put("correlationId", correlationId);
            }

            if (event.eventId() != null) {
                MDC.put("eventId", event.eventId().toString());
            }

            action.run();

        } finally {
            MDC.remove("correlationId");
            MDC.remove("eventId");
        }
    }
}
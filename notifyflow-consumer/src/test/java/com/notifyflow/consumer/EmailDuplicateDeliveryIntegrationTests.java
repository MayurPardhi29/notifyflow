
package com.notifyflow.consumer;

import com.notifyflow.common.constants.RabbitMQConstants;
import com.notifyflow.common.event.NotificationEvent;
import com.notifyflow.consumer.config.IntegrationTestContainers;

import io.micrometer.core.instrument.MeterRegistry;

import org.junit.jupiter.api.Test;

import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;

@SpringBootTest
class EmailDuplicateDeliveryIntegrationTests
        extends IntegrationTestContainers {

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private MeterRegistry meterRegistry;

    @Test
    void duplicateRabbitMqDeliveryProcessesEventOnlyOnce() {

        UUID eventId = UUID.randomUUID();

        NotificationEvent event = new NotificationEvent(
                eventId,
                "Duplicate delivery integration test",
                Instant.now()
        );

        double processedBefore = meterRegistry.counter(
                "notifyflow.events.processed",
                "consumer", "EMAIL"
        ).count();

        double duplicatesBefore = meterRegistry.counter(
                "notifyflow.events.duplicates",
                "consumer", "EMAIL"
        ).count();

        // Publish the same event for the first time.
        rabbitTemplate.convertAndSend(
                "",
                RabbitMQConstants.EMAIL_QUEUE,
                event
        );

        // Publish the exact same event again.
        rabbitTemplate.convertAndSend(
                "",
                RabbitMQConstants.EMAIL_QUEUE,
                event
        );

        // Wait until the duplicate has been detected.
        await()
                .pollInterval(Duration.ofMillis(200))
                .atMost(Duration.ofSeconds(20))
                .untilAsserted(() -> {

                    assertEquals(
                            1,
                            processedCount(eventId),
                            "The event must be processed only once"
                    );

                    assertEquals(
                            processedBefore + 1,
                            meterRegistry.counter(
                                    "notifyflow.events.processed",
                                    "consumer", "EMAIL"
                            ).count(),
                            "Processed metric must increment only once"
                    );

                    assertEquals(
                            duplicatesBefore + 1,
                            meterRegistry.counter(
                                    "notifyflow.events.duplicates",
                                    "consumer", "EMAIL"
                            ).count(),
                            "Duplicate metric must increment once"
                    );
                });
    }

    private int processedCount(UUID eventId) {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM processed_events
                WHERE event_id = ?
                  AND consumer_name = 'EMAIL'
                """,
                Integer.class,
                eventId
        );
    }
}

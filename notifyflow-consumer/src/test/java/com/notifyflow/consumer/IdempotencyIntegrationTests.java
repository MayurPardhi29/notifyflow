
package com.notifyflow.consumer;

import com.notifyflow.common.event.NotificationEvent;
import com.notifyflow.consumer.config.IntegrationTestContainers;
import com.notifyflow.consumer.service.IdempotencyService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class IdempotencyIntegrationTests extends IntegrationTestContainers {

    @Autowired
    private IdempotencyService idempotencyService;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void firstDeliveryProcessesAndSecondDeliveryIsIgnored() {
        NotificationEvent event = event("idempotency-test");
        AtomicInteger actionCalls = new AtomicInteger();

        assertTrue(idempotencyService.processOnce(
                event, "TEST", actionCalls::incrementAndGet
        ));

        assertFalse(idempotencyService.processOnce(
                event, "TEST", actionCalls::incrementAndGet
        ));

        assertEquals(1, actionCalls.get());
        assertEquals(1, processedCount(event.eventId(), "TEST"));
    }

    @Test
    void failedBusinessActionRollsBackIdempotencyInsert() {
        NotificationEvent event = event("rollback-test");

        assertThrows(IllegalStateException.class, () ->
                idempotencyService.processOnce(
                        event,
                        "ROLLBACK_TEST",
                        () -> {
                            throw new IllegalStateException(
                                    "simulated failure"
                            );
                        }
                )
        );

        assertEquals(
                0,
                processedCount(event.eventId(), "ROLLBACK_TEST")
        );
    }

    @Test
    void concurrentDuplicateDeliveriesExecuteBusinessActionOnlyOnce()
            throws Exception {

        NotificationEvent event = event("concurrent-test");
        AtomicInteger actionCalls = new AtomicInteger();

        int workers = 8;

        ExecutorService executor =
                Executors.newFixedThreadPool(workers);

        CountDownLatch ready = new CountDownLatch(workers);
        CountDownLatch start = new CountDownLatch(1);

        try {
            Future<?>[] futures = new Future<?>[workers];

            for (int i = 0; i < workers; i++) {
                futures[i] = executor.submit(() -> {
                    ready.countDown();

                    if (!start.await(10, TimeUnit.SECONDS)) {
                        throw new IllegalStateException(
                                "Start gate timed out"
                        );
                    }

                    idempotencyService.processOnce(
                            event,
                            "CONCURRENT_TEST",
                            actionCalls::incrementAndGet
                    );

                    return null;
                });
            }

            assertTrue(ready.await(10, TimeUnit.SECONDS));
            start.countDown();

            for (Future<?> future : futures) {
                future.get(20, TimeUnit.SECONDS);
            }

        } finally {
            executor.shutdownNow();
        }

        assertEquals(1, actionCalls.get());
        assertEquals(
                1,
                processedCount(event.eventId(), "CONCURRENT_TEST")
        );
    }

    private int processedCount(UUID eventId, String consumerName) {
        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM processed_events
                WHERE event_id = ?
                  AND consumer_name = ?
                """,
                Integer.class,
                eventId,
                consumerName
        );
    }

    private NotificationEvent event(String message) {
        return new NotificationEvent(
                UUID.randomUUID(),
                message,
                Instant.now()
        );
    }
}

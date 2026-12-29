
package com.notifyflow.consumer.service;

import com.notifyflow.common.event.NotificationEvent;
import com.notifyflow.consumer.metrics.NotifyFlowMetrics;
import com.notifyflow.consumer.repository.ProcessedEventRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

@Service
public class IdempotencyService {

    private final ProcessedEventRepository repository;
    private final NotifyFlowMetrics metrics;

    public IdempotencyService(
            ProcessedEventRepository repository,
            NotifyFlowMetrics metrics
    ) {
        this.repository = repository;
        this.metrics = metrics;
    }

    @Transactional
    public boolean processOnce(
            NotificationEvent event,
            String consumerName,
            Runnable processingAction
    ) {

        int inserted = repository.insertIfAbsent(
                event.eventId(),
                consumerName,
                Instant.now()
        );

        if (inserted == 0) {

            metrics.recordDuplicate(consumerName);

            System.out.println(
                    "Duplicate event ignored by " + consumerName
                            + ": " + event.eventId()
            );

            return false;
        }

        long startTime = System.nanoTime();

        try {
            processingAction.run();

        } finally {
            long durationNanos =
                    System.nanoTime() - startTime;

            metrics.recordProcessingDuration(
                    consumerName,
                    durationNanos
            );
        }

        metrics.recordProcessed(consumerName);

        return true;
    }
}

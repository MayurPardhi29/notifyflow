
package com.notifyflow.userservice.metrics;

import com.notifyflow.userservice.entity.OutboxStatus;
import com.notifyflow.userservice.repository.OutboxEventRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

@Component
public class OutboxMetrics {

    private final OutboxEventRepository repository;

    private final AtomicLong pendingEvents = new AtomicLong();
    private final AtomicLong processingEvents = new AtomicLong();
    private final AtomicLong publishedEvents = new AtomicLong();
    private final AtomicLong failedEvents = new AtomicLong();

    private final Counter publishedCounter;
    private final Counter publishFailureCounter;

    public OutboxMetrics(
            MeterRegistry registry,
            OutboxEventRepository repository
    ) {
        this.repository = repository;

        this.publishedCounter = Counter.builder(
                        "notifyflow.outbox.published"
                ).description("Total outbox events successfully published")
                .register(registry);

        this.publishFailureCounter = Counter.builder(
                        "notifyflow.outbox.publish.failures"
                ).description("Total outbox publishing failures")
                .register(registry);

        Gauge.builder(
                        "notifyflow.outbox.events",
                        pendingEvents,
                        AtomicLong::get
                ).tag("status", "PENDING")
                .description("Current outbox events by status")
                .register(registry);

        Gauge.builder(
                        "notifyflow.outbox.events",
                        processingEvents,
                        AtomicLong::get
                ).tag("status", "PROCESSING")
                .description("Current outbox events by status")
                .register(registry);

        Gauge.builder(
                        "notifyflow.outbox.events",
                        publishedEvents,
                        AtomicLong::get
                ).tag("status", "PUBLISHED")
                .description("Current outbox events by status")
                .register(registry);

        Gauge.builder(
                        "notifyflow.outbox.events",
                        failedEvents,
                        AtomicLong::get
                ).tag("status", "FAILED")
                .description("Current outbox events by status")
                .register(registry);
    }

    public void recordPublished() {
        publishedCounter.increment();
    }

    public void recordPublishFailure() {
        publishFailureCounter.increment();
    }

    @Scheduled(
            fixedDelay = 10000,
            initialDelay = 1000
    )
    public void refreshOutboxGauges() {

        pendingEvents.set(
                repository.countByStatus(OutboxStatus.PENDING)
        );

        processingEvents.set(
                repository.countByStatus(OutboxStatus.PROCESSING)
        );

        publishedEvents.set(
                repository.countByStatus(OutboxStatus.PUBLISHED)
        );

        failedEvents.set(
                repository.countByStatus(OutboxStatus.FAILED)
        );
    }
}

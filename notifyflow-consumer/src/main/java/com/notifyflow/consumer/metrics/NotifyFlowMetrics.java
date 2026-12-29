
package com.notifyflow.consumer.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
public class NotifyFlowMetrics {

    private final MeterRegistry registry;

    public NotifyFlowMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    public void recordProcessed(String consumerName) {
        registry.counter(
                "notifyflow.events.processed",
                "consumer", consumerName
        ).increment();
    }

    public void recordDuplicate(String consumerName) {
        registry.counter(
                "notifyflow.events.duplicates",
                "consumer", consumerName
        ).increment();
    }

    public void recordProcessingDuration(
            String consumerName,
            long durationNanos
    ) {
        Timer.builder("notifyflow.events.processing.duration")
                .description("Time spent processing notification events")
                .tag("consumer", consumerName)
                .register(registry)
                .record(durationNanos, TimeUnit.NANOSECONDS);
    }
}

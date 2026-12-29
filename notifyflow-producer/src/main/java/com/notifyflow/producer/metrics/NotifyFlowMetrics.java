package com.notifyflow.producer.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

@Component
public class NotifyFlowMetrics {

    private final MeterRegistry registry;

    public NotifyFlowMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    public void recordPublished(String exchange, String routingKey) {
        registry.counter(
                "notifyflow.events.published",
                "exchange", exchange,
                "routingKey", routingKey
        ).increment();
    }

    public void recordReturned(String exchange, String routingKey) {
        registry.counter(
                "notifyflow.events.returned",
                "exchange", exchange,
                "routingKey", routingKey
        ).increment();
    }

    public void recordNacked(String exchange, String routingKey) {
        registry.counter(
                "notifyflow.events.nacked",
                "exchange", exchange,
                "routingKey", routingKey
        ).increment();
    }
}
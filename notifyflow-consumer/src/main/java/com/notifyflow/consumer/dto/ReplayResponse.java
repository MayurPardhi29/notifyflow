package com.notifyflow.consumer.dto;

import java.util.UUID;

public record ReplayResponse(
        UUID eventId,
        String originalCorrelationId,
        String replayCorrelationId,
        int replayCount,
        String status,
        String details
) {}
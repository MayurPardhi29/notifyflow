package com.notifyflow.common.event;

import java.time.Instant;
import java.util.UUID;

public record NotificationEvent(
        UUID eventId,
        String message,
        Instant createdAt
) {
}

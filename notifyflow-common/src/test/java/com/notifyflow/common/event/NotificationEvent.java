//
//package com.notifyflow.common.event;
//
//import org.junit.jupiter.api.Test;
//
//import java.time.Instant;
//import java.util.UUID;
//
//import static org.junit.jupiter.api.Assertions.*;
//
//class NotificationEventTest {
//
//    @Test
//    void shouldCreateNotificationEvent() {
//
//        UUID eventId = UUID.randomUUID();
//        Instant createdAt = Instant.now();
//
//        NotificationEvent event = new NotificationEvent(
//                eventId,
//                "Welcome to NotifyFlow!",
//                createdAt
//        );
//
//        assertEquals(eventId, event.eventId());
//        assertEquals("Welcome to NotifyFlow!", event.message());
//        assertEquals(createdAt, event.createdAt());
//    }
//}
////
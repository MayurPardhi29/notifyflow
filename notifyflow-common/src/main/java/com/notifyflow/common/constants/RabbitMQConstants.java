
package com.notifyflow.common.constants;

public final class RabbitMQConstants {

    private RabbitMQConstants() {
        // Prevent object creation
    }

    // DIRECT EXCHANGE
    public static final String DIRECT_EXCHANGE =
            "notifyflow.direct.exchange";

    public static final String EMAIL_QUEUE =
            "notifyflow.email.queue";

    public static final String INAPP_QUEUE =
            "notifyflow.inapp.queue";

    public static final String AUDIT_QUEUE =
            "notifyflow.audit.queue";

    public static final String USER_REGISTERED =
            "user.registered";


    // FANOUT EXCHANGE
    public static final String FANOUT_EXCHANGE =
            "notifyflow.fanout.exchange";


    // TOPIC EXCHANGE
    public static final String TOPIC_EXCHANGE =
            "notifyflow.topic.exchange";

    public static final String USER_EVENTS_QUEUE =
            "notifyflow.user.events.queue";

    public static final String NOTIFICATION_EVENTS_QUEUE =
            "notifyflow.notification.events.queue";

    public static final String ALL_EVENTS_QUEUE =
            "notifyflow.all.events.queue";

    public static final String USER_ROUTING_PATTERN =
            "user.*";

    public static final String NOTIFICATION_ROUTING_PATTERN =
            "notification.#";

    public static final String ALL_ROUTING_PATTERN =
            "#";

    public static final String IDEMPOTENCY_TEST_QUEUE =
            "notifyflow.idempotency.test.queue";

    public static final String IDEMPOTENCY_TEST_ROUTING_KEY =
            "idempotency.test";

    // DEAD LETTER TEST
    public static final String DEADLETTER_TEST_QUEUE =
            "notifyflow.deadletter.test.queue";

    public static final String DEADLETTER_TEST_ROUTING_KEY =
            "deadletter.test";
}

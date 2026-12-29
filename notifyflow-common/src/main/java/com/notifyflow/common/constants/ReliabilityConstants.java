package com.notifyflow.common.constants;

public final class ReliabilityConstants {

    private ReliabilityConstants() {}

    // Dead Letter Exchange
    public static final String DLX = "notifyflow.dlx";

    // Dead Letter Queues
    public static final String EMAIL_DLQ = "notifyflow.email.dlq";
    public static final String INAPP_DLQ = "notifyflow.inapp.dlq";
    public static final String AUDIT_DLQ = "notifyflow.audit.dlq";
    public static final String USER_EVENTS_DLQ = "notifyflow.user.events.dlq";
    public static final String NOTIFICATION_EVENTS_DLQ =
            "notifyflow.notification.events.dlq";
    public static final String ALL_EVENTS_DLQ = "notifyflow.all.events.dlq";

    // Dead-letter routing keys
    public static final String EMAIL_DLQ_KEY = "email.dlq";
    public static final String INAPP_DLQ_KEY = "inapp.dlq";
    public static final String AUDIT_DLQ_KEY = "audit.dlq";
    public static final String USER_EVENTS_DLQ_KEY = "user.events.dlq";
    public static final String NOTIFICATION_EVENTS_DLQ_KEY =
            "notification.events.dlq";
    public static final String ALL_EVENTS_DLQ_KEY = "all.events.dlq";

    // Dead-letter test
    public static final String DEADLETTER_TEST_DLQ =
            "notifyflow.deadletter.test.dlq";
    public static final String DEADLETTER_TEST_DLQ_KEY =
            "deadletter.test.dlq";

    // Existing DLQ replay configuration
    public static final int MAX_REPLAY_ATTEMPTS = 3;
    public static final String REPLAY_COUNT_HEADER =
            "notifyflow-replay-count";
    public static final String ORIGINAL_CORRELATION_ID_HEADER =
            "notifyflow-original-correlation-id";

    // Email delayed retry configuration
    public static final String EMAIL_RETRY_10S_QUEUE =
            "notifyflow.email.retry.10s";
    public static final String EMAIL_RETRY_30S_QUEUE =
            "notifyflow.email.retry.30s";
    public static final String EMAIL_RETRY_60S_QUEUE =
            "notifyflow.email.retry.60s";

    public static final String EMAIL_RETRY_COUNT_HEADER =
            "notifyflow-email-retry-count";

    public static final int EMAIL_RETRY_10S_TTL = 10_000;
    public static final int EMAIL_RETRY_30S_TTL = 30_000;
    public static final int EMAIL_RETRY_60S_TTL = 60_000;

    public static final int MAX_EMAIL_RETRIES = 3;

    public static final String FAILURE_TYPE_HEADER =
            "notifyflow-failure-type";

    public static final String FAILURE_REASON_HEADER =
            "notifyflow-failure-reason";

    public static final String ORIGINAL_QUEUE_HEADER =
            "notifyflow-original-queue";
}

package com.notifyflow.consumer.entity;

import jakarta.persistence.*;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(
        name = "dlq_replay_audit",
        indexes = {
                @Index(
                        name = "idx_dlq_audit_event_id",
                        columnList = "event_id"
                ),
                @Index(
                        name = "idx_dlq_audit_requested_at",
                        columnList = "requested_at"
                )
        }
)
public class DlqReplayAudit {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "event_id", nullable = false)
    private UUID eventId;

    @Column(name = "source_queue", nullable = false, length = 150)
    private String sourceQueue;

    @Column(name = "target_queue", nullable = false, length = 150)
    private String targetQueue;

    @Column(name = "original_correlation_id", length = 100)
    private String originalCorrelationId;

    @Column(name = "replay_correlation_id", length = 100)
    private String replayCorrelationId;

    @Column(name = "replay_count", nullable = false)
    private int replayCount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 40)
    private ReplayStatus status;

    @Column(name = "failure_reason", length = 2000)
    private String failureReason;

    @Column(name = "requested_at", nullable = false)
    private Instant requestedAt;

    protected DlqReplayAudit() {
        // Required by JPA
    }

    public DlqReplayAudit(
            UUID eventId,
            String sourceQueue,
            String targetQueue,
            String originalCorrelationId,
            String replayCorrelationId,
            int replayCount,
            ReplayStatus status,
            String failureReason
    ) {
        this.eventId = eventId;
        this.sourceQueue = sourceQueue;
        this.targetQueue = targetQueue;
        this.originalCorrelationId = originalCorrelationId;
        this.replayCorrelationId = replayCorrelationId;
        this.replayCount = replayCount;
        this.status = status;
        this.failureReason = failureReason;
        this.requestedAt = Instant.now();
    }

    public UUID getId() {
        return id;
    }

    public UUID getEventId() {
        return eventId;
    }

    public String getSourceQueue() {
        return sourceQueue;
    }

    public String getTargetQueue() {
        return targetQueue;
    }

    public String getOriginalCorrelationId() {
        return originalCorrelationId;
    }

    public String getReplayCorrelationId() {
        return replayCorrelationId;
    }

    public int getReplayCount() {
        return replayCount;
    }

    public ReplayStatus getStatus() {
        return status;
    }

    public String getFailureReason() {
        return failureReason;
    }

    public Instant getRequestedAt() {
        return requestedAt;
    }
}

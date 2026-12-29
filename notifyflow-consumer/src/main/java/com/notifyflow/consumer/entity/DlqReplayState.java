package com.notifyflow.consumer.entity;

import jakarta.persistence.*;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(
        name = "dlq_replay_state",
        uniqueConstraints = {
                @UniqueConstraint(
                        name = "uk_dlq_replay_event_source",
                        columnNames = {"event_id", "source_queue"}
                )
        }
)
public class DlqReplayState {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "event_id", nullable = false)
    private UUID eventId;

    @Column(name = "source_queue", nullable = false, length = 150)
    private String sourceQueue;

    @Column(name = "replay_count", nullable = false)
    private int replayCount;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected DlqReplayState() {
    }
}
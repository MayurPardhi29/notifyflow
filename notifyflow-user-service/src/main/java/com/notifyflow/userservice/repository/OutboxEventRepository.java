
package com.notifyflow.userservice.repository;

import com.notifyflow.userservice.entity.OutboxEvent;
import com.notifyflow.userservice.entity.OutboxStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.jpa.repository.Modifying;

import java.util.List;
import java.util.UUID;

public interface OutboxEventRepository
        extends JpaRepository<OutboxEvent, UUID> {

    @Query(value = """
            SELECT *
            FROM outbox_events
            WHERE status = 'PENDING'
              AND next_attempt_at <= CURRENT_TIMESTAMP
            ORDER BY created_at
            LIMIT 100
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> claimPendingBatch();

    @Modifying
    @Query(value = """
            UPDATE outbox_events
            SET status = 'PENDING',
                processing_started_at = NULL,
                next_attempt_at = CURRENT_TIMESTAMP
            WHERE status = 'PROCESSING'
              AND processing_started_at <
                  CURRENT_TIMESTAMP - INTERVAL '2 minutes'
            """, nativeQuery = true)
    int recoverStuckEvents();

    long countByStatus(OutboxStatus status);
}

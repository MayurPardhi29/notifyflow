
package com.notifyflow.consumer.service;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

@Service
public class ReplayAttemptService {

    @PersistenceContext
    private EntityManager entityManager;

    public record ReplayAttempt(int count, boolean allowed) {}

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public ReplayAttempt consumeAttempt(
            UUID eventId,
            String sourceQueue,
            int maxAttempts
    ) {

        String incrementSql = """
                INSERT INTO dlq_replay_state
                    (id, event_id, source_queue, replay_count, updated_at)
                VALUES
                    (:id, :eventId, :sourceQueue, 1, CURRENT_TIMESTAMP)
                ON CONFLICT (event_id, source_queue)
                DO UPDATE SET
                    replay_count = dlq_replay_state.replay_count + 1,
                    updated_at = CURRENT_TIMESTAMP
                WHERE dlq_replay_state.replay_count < :maxAttempts
                RETURNING replay_count
                """;

        List<?> result = entityManager
                .createNativeQuery(incrementSql)
                .setParameter("id", UUID.randomUUID())
                .setParameter("eventId", eventId)
                .setParameter("sourceQueue", sourceQueue)
                .setParameter("maxAttempts", maxAttempts)
                .getResultList();

        if (!result.isEmpty()) {
            int count = ((Number) result.getFirst()).intValue();
            return new ReplayAttempt(count, true);
        }

        String currentCountSql = """
                SELECT replay_count
                FROM dlq_replay_state
                WHERE event_id = :eventId
                  AND source_queue = :sourceQueue
                """;

        Number currentCount = (Number) entityManager
                .createNativeQuery(currentCountSql)
                .setParameter("eventId", eventId)
                .setParameter("sourceQueue", sourceQueue)
                .getSingleResult();

        return new ReplayAttempt(currentCount.intValue(), false);
    }
}

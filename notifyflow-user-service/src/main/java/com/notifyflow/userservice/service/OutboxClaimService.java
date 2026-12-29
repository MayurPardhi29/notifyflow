
package com.notifyflow.userservice.service;

import com.notifyflow.userservice.entity.OutboxEvent;
import com.notifyflow.userservice.repository.OutboxEventRepository;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
public class OutboxClaimService {

    private final OutboxEventRepository repository;

    public OutboxClaimService(OutboxEventRepository repository) {
        this.repository = repository;
    }

    @Transactional
    public List<OutboxEvent> claimBatch() {

        List<OutboxEvent> events =
                repository.claimPendingBatch();

        events.forEach(OutboxEvent::markProcessing);

        return events;
    }

    @Scheduled(fixedDelay = 30000)
    @Transactional
    public void recoverStuckEvents() {

        int recovered = repository.recoverStuckEvents();

        if (recovered > 0) {
            System.out.println(
                    "OUTBOX RECOVERY | recovered=" + recovered
            );
        }
    }
}

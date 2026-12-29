
package com.notifyflow.consumer.repository;

import com.notifyflow.consumer.entity.DlqReplayAudit;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface DlqReplayAuditRepository
        extends JpaRepository<DlqReplayAudit, UUID> {

    List<DlqReplayAudit> findByEventIdOrderByRequestedAtDesc(
            UUID eventId
    );
}

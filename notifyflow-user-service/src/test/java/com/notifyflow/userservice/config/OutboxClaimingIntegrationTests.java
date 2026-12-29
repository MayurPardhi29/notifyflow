
package com.notifyflow.userservice.config;

import com.notifyflow.userservice.entity.OutboxEvent;
import com.notifyflow.userservice.repository.OutboxEventRepository;
import com.notifyflow.userservice.service.OutboxClaimService;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.*;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

@DataJpaTest
@Import(OutboxClaimService.class)
class OutboxClaimingIntegrationTests {

    static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:17")
                    .withDatabaseName("outbox_claim_test")
                    .withUsername("test_user")
                    .withPassword("test_password");

    static {
        POSTGRES.start();
    }

    @DynamicPropertySource
    public static void postgresProperties(
            DynamicPropertyRegistry registry) {

        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.jpa.hibernate.ddl-auto", () -> "create-drop");
    }

    @Autowired
    private OutboxEventRepository repository;

    @Autowired
    private OutboxClaimService claimService;

    @Test
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    void concurrentPublisherInstancesClaimDistinctRows()
            throws Exception {

        repository.deleteAll();

        List<OutboxEvent> batch = new ArrayList<>();

        for (int i = 0; i < 150; i++) {
            batch.add(new OutboxEvent(
                    "TEST",
                    UUID.randomUUID(),
                    "TEST_EVENT",
                    "test.exchange",
                    "test.routing",
                    "{\"index\":" + i + "}"
            ));
        }

        repository.saveAll(batch);

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        CountDownLatch start = new CountDownLatch(1);

        try {
            Future<List<OutboxEvent>> first = executor.submit(() -> {
                start.await();
                return claimService.claimBatch();
            });

            Future<List<OutboxEvent>> second = executor.submit(() -> {
                start.await();
                return claimService.claimBatch();
            });

            start.countDown();

            List<OutboxEvent> firstBatch =
                    first.get(30, TimeUnit.SECONDS);

            List<OutboxEvent> secondBatch =
                    second.get(30, TimeUnit.SECONDS);

            Set<UUID> claimedIds = new HashSet<>();

            firstBatch.forEach(event -> claimedIds.add(event.getId()));

            int beforeSecondInsert = claimedIds.size();

            secondBatch.forEach(event -> claimedIds.add(event.getId()));

            assertEquals(
                    firstBatch.size() + secondBatch.size(),
                    claimedIds.size(),
                    "Two publisher instances must never claim the same row"
            );

            assertEquals(
                    150,
                    claimedIds.size(),
                    "Two batches should claim all 150 eligible records"
            );

            assertTrue(beforeSecondInsert > 0);

        } finally {
            executor.shutdownNow();
        }
    }
}

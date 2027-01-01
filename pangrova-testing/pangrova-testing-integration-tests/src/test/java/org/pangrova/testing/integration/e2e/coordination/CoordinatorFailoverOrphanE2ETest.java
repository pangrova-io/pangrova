package org.pangrova.testing.integration.e2e.coordination;

import org.pangrova.coordinator.coordination.LeaseBackedLeaderElection;
import org.pangrova.types.value.TypedRow;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;
import org.pangrova.server.coordinator.bootstrap.MetaElectionFixture;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Recover yielded execution owners through a different signed Coordinator, then retire exactly once. */
@DisplayName("Coordinator Failover Orphan Query E2E")
class CoordinatorFailoverOrphanE2ETest extends SqlE2ETestBase {

    private static final String CATALOG = "iceberg_catalog";
    private static final String SCHEMA = "default";
    private static final long LEASE_MS = 5000;

    private static final String ORIGINAL = "coordinator-1";
    private static final String SUCCESSOR = "coordinator-2";
    private static final Duration LEASE = Duration.ofSeconds(30);
    private MetaElectionFixture election;
    private FencedLeaderElectionTestDriver backend;

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(ConnectorTestConfig.icebergLocal(
                CATALOG, SCHEMA, icebergWarehouse().toString()));
    }

    @BeforeEach
    void initInfrastructure() throws Exception {
        election = new MetaElectionFixture(tempDir);
        backend = new FencedLeaderElectionTestDriver(new LeaseBackedLeaderElection(election));
    }

    @AfterEach
    void cleanup() throws Exception {
        try (var authority = election) {
            backend.release(ORIGINAL);
            backend.release(SUCCESSOR);
        }
    }

    private Map<String, ExecutionAnchor> relinquish(String... ids) {
        assertThat(backend.tryAcquire(ORIGINAL, LEASE_MS)).isTrue();
        var previous = election.anchors(ORIGINAL);
        var selected = java.util.Arrays.stream(ids).collect(Collectors.toMap(id -> id,
                id -> previous.tryAcquire(id, ORIGINAL, "incarnation-1", LEASE).orElseThrow()));
        selected.forEach((id, grant) -> assertThat(election.anchors(SUCCESSOR).current(id)).contains(grant));
        assertThat(previous.yieldOwned(ORIGINAL, "incarnation-1")).isEqualTo(ids.length);
        assertThat(backend.release(ORIGINAL)).isTrue();
        selected.forEach((id, initial) -> {
            assertThat(election.anchors(SUCCESSOR).current(id)).isEmpty();
            var persisted = election.persisted(SUCCESSOR, id).orElseThrow();
            assertThat(persisted.ownerId()).isEqualTo(initial.ownerId());
            assertThat(persisted.fencingToken()).isEqualTo(initial.fencingToken());
            assertThat(previous.isQueryRetired(id)).isFalse();
        });
        return selected;
    }

    private void reclaim(Map<String, ExecutionAnchor> orphaned) {
        assertThat(backend.tryAcquire(SUCCESSOR, LEASE_MS)).isTrue();
        var next = election.anchors(SUCCESSOR);
        var claimed = next.claimExpired(SUCCESSOR, "incarnation-2", LEASE, 8);
        assertThat(claimed).extracting(ExecutionAnchor::executionId)
                .containsExactlyInAnyOrderElementsOf(orphaned.keySet());
        for (var grant : claimed) {
            String id = grant.executionId();
            var old = orphaned.get(id);
            assertThat(grant.ownerId()).isEqualTo(SUCCESSOR);
            assertThat(grant.fencingToken()).isGreaterThan(old.fencingToken());
            assertThat(election.anchors(ORIGINAL).release(old)).isFalse();
            assertThat(next.releaseDrainedQuery(grant, false)).isTrue();
            assertThat(election.anchors(ORIGINAL).isQueryRetired(id)).isTrue();
            assertThat(election.anchors(ORIGINAL).current(id)).isEmpty();
        }
        assertThat(next.claimExpired(SUCCESSOR, "incarnation-2", LEASE, 8)).isEmpty();
    }

    @Test
    void orphanedQueryRecordedOnShutdown() {
        assertThat(relinquish("query-001")).containsOnlyKeys("query-001");
    }

    @Test
    void newCoordinatorReclaimsOrphanedQueries() {
        reclaim(relinquish("query-001", "query-002"));
    }

    @Test
    void queryExecutionSucceedsAfterOrphanReclamation() {
        reclaim(relinquish("query-old"));

        // New queries should execute normally
        String tableName = "orphan_test_" + Long.toHexString(System.nanoTime());
        dataSetup.createTestTable(CATALOG, SCHEMA, tableName,
                "id BIGINT, value BIGINT");
        sqlRunner.execute(String.format(
                "INSERT INTO %s.%s.%s (id, value) VALUES (1, 100), (2, 200)",
                CATALOG, SCHEMA, tableName));

        List<TypedRow> rows = sqlRunner.execute(String.format(
                "SELECT SUM(value) AS total FROM %s.%s.%s",
                CATALOG, SCHEMA, tableName));

        assertThat(rows).hasSize(1);
        long total = ((Number) rows.get(0).getRaw("total")).longValue();
        assertThat(total).isEqualTo(300L);
    }
}

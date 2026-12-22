package org.pangrova.persistence.table.postgresql.maintenance;

import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.table.api.enums.TableControlProvenance;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.TableMaintenancePolicy;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.maintenance.MaintenanceRunTransition;
import org.pangrova.table.maintenance.TableControlMaintenanceService;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.ContainerTestBase;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@Tag("integration")
class JdbcTableControlMaintenanceStoreTest extends ContainerTestBase {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    private DataSource dataSource;
    private JdbcTableControlMaintenanceStore store;

    @BeforeEach
    void setUp() throws java.sql.SQLException {
        dataSource = MigratedPostgres.create();
        store = new JdbcTableControlMaintenanceStore(dataSource);
    }

    @Test
    void policyPageDistinguishesDefaultFromExplicitlyEmptyWithoutReturningUnrequestedIds() {
        var disabled = new TableMaintenancePolicy(UUID.randomUUID(), Set.of(), 10, Duration.ofDays(3),
                Duration.ofDays(7), true, "operator", NOW);
        var enabled = new TableMaintenancePolicy(UUID.randomUUID(), Set.of(MaintenanceOperation.COMPACT), 10,
                Duration.ofDays(3), Duration.ofDays(7), true, "operator", NOW);
        store.savePolicy(disabled);
        store.savePolicy(enabled);
        assertThat(store.findPolicies(Set.of(disabled.tableId(), UUID.randomUUID())))
                .containsExactlyInAnyOrderEntriesOf(Map.of(disabled.tableId(), disabled));
        assertThat(store.findPolicies(Set.of(enabled.tableId(), disabled.tableId())))
                .containsExactlyInAnyOrderEntriesOf(Map.of(enabled.tableId(), enabled, disabled.tableId(), disabled));
        assertThat(store.findPolicies(Set.of())).isEmpty();
    }

    @Test
    void policySurvivesAStoreRestart() {
        UUID tableId = UUID.randomUUID();
        TableMaintenancePolicy policy = new TableMaintenancePolicy(tableId,
                Set.of(MaintenanceOperation.COMPACT, MaintenanceOperation.EXPIRE_SNAPSHOTS),
                5, Duration.ofHours(48), Duration.ofHours(72), true, "alice", NOW);
        store.savePolicy(policy);

        TableMaintenancePolicy reloaded = new JdbcTableControlMaintenanceStore(dataSource)
                .findPolicy(tableId).orElseThrow();

        assertThat(reloaded.enabledOperations()).containsExactlyInAnyOrder(
                MaintenanceOperation.COMPACT, MaintenanceOperation.EXPIRE_SNAPSHOTS);
        assertThat(reloaded.retainLast()).isEqualTo(5);
        assertThat(reloaded.orphanFileAge()).isEqualTo(Duration.ofHours(48));
        assertThat(reloaded.snapshotRetention()).isEqualTo(Duration.ofHours(72));
        assertThat(reloaded.requireStableExternalVersion()).isTrue();
        assertThat(reloaded.updatedBy()).isEqualTo("alice");
        assertThat(reloaded.updatedAt()).isEqualTo(NOW);
    }

    @Test
    void policyCanBeUpdatedInPlace() {
        UUID tableId = UUID.randomUUID();
        store.savePolicy(new TableMaintenancePolicy(tableId, Set.of(), 10,
                Duration.ofDays(3), Duration.ofDays(7), true, "alice", NOW));
        store.savePolicy(new TableMaintenancePolicy(tableId,
                Set.of(MaintenanceOperation.COMPACT), 20,
                Duration.ofDays(4), Duration.ofDays(9), false, "bob", NOW.plusSeconds(5)));

        TableMaintenancePolicy reloaded = store.findPolicy(tableId).orElseThrow();
        assertThat(reloaded.enabledOperations()).containsExactly(MaintenanceOperation.COMPACT);
        assertThat(reloaded.retainLast()).isEqualTo(20);
        assertThat(reloaded.updatedBy()).isEqualTo("bob");
    }

    @Test
    void emptyOperationSetRoundTrips() {
        UUID tableId = UUID.randomUUID();
        store.savePolicy(new TableMaintenancePolicy(tableId, java.util.Set.of(), 10,
                java.time.Duration.ofDays(3), java.time.Duration.ofDays(7), true, "", NOW));

        assertThat(store.findPolicy(tableId).orElseThrow().enabledOperations()).isEmpty();
    }

    @Test
    void runsAreOrderedNewestFirstAndFinishInPlace() {
        UUID tableId = UUID.randomUUID();
        TableControlRecord record = record(tableId, "orders");
        TableMaintenanceRun first = TableMaintenanceRun.running(record,
                MaintenanceOperation.COMPACT, "MANUAL", "v1", "alice", NOW);
        TableMaintenanceRun second = TableMaintenanceRun.running(record,
                MaintenanceOperation.VACUUM, "MANUAL", "v2", "bob", NOW.plusSeconds(60));
        store.createRun(first);
        store.createRun(second);

        store.applyTerminalTransition(new MaintenanceRunTransition(first, first.finished(MaintenanceRunState.SUCCEEDED, "v2",
                Map.of("files", "3"), NOW.plusSeconds(30))));

        var runs = store.listRuns(tableId, 10);
        assertThat(runs).extracting(TableMaintenanceRun::operation)
                .containsExactly(MaintenanceOperation.VACUUM, MaintenanceOperation.COMPACT);
        TableMaintenanceRun reloaded = runs.get(1);
        assertThat(reloaded.state()).isEqualTo(MaintenanceRunState.SUCCEEDED);
        assertThat(reloaded.versionAfter()).isEqualTo("v2");
        assertThat(reloaded.details()).containsEntry("files", "3");
        assertThat(reloaded.finishedAt()).isEqualTo(NOW.plusSeconds(30));
    }

    @Test
    void runsAreScopedToTheirTableId() {
        UUID firstTable = UUID.randomUUID();
        UUID secondTable = UUID.randomUUID();
        store.createRun(TableMaintenanceRun.running(record(firstTable, "orders"),
                MaintenanceOperation.COMPACT, "MANUAL", "v1", "alice", NOW));
        store.createRun(TableMaintenanceRun.running(record(secondTable, "customers"),
                MaintenanceOperation.COMPACT, "MANUAL", "v1", "alice", NOW));

        assertThat(store.listRuns(firstTable, 10)).hasSize(1);
        assertThat(store.listRuns(secondTable, 10)).hasSize(1);
        assertThat(store.listRuns(UUID.randomUUID(), 10)).isEmpty();
    }

    @Test
    void latestTerminalAttemptsUseExactCompletedActionRatherThanRecentMixedHistory() {
        verifyTerminalAttempts(dataSource);
    }

    static void verifyTerminalAttempts(DataSource db) {
        var store = new JdbcTableControlMaintenanceStore(db);
        var table = record(UUID.randomUUID(), "mixed");
        var other = record(UUID.randomUUID(), "other");
        // Older start, newer actual completion. Cooldown follows completion rather than admission.
        var expiry = complete(store, table, MaintenanceOperation.EXPIRE_SNAPSHOTS,
                NOW, NOW.plusSeconds(500), MaintenanceRunState.SUCCEEDED);
        complete(store, table, MaintenanceOperation.EXPIRE_SNAPSHOTS,
                NOW.plusSeconds(1), NOW.plusSeconds(2), MaintenanceRunState.FAILED);
        var vacuum = complete(store, table, MaintenanceOperation.VACUUM,
                NOW, NOW.plusSeconds(3), MaintenanceRunState.SKIPPED);
        for (int index = 4; index < 140; index++) {
            complete(store, table, MaintenanceOperation.OPTIMIZE,
                    NOW.plusSeconds(index), NOW.plusSeconds(index + 1), MaintenanceRunState.SUCCEEDED);
        }
        var compact = complete(store, table, MaintenanceOperation.COMPACT,
                NOW.plusSeconds(140), NOW.plusSeconds(144), MaintenanceRunState.SUCCEEDED);
        store.createRun(TableMaintenanceRun.running(table, MaintenanceOperation.EXPIRE_SNAPSHOTS,
                "MANUAL", "v1", "alice", NOW.plusSeconds(700)));
        complete(store, other, MaintenanceOperation.EXPIRE_SNAPSHOTS,
                NOW.plusSeconds(700), NOW.plusSeconds(701), MaintenanceRunState.SUCCEEDED);

        var reader = new JdbcTableControlMaintenanceStore(db);
        assertThat(reader.listRuns(table.tableId(), 100)).doesNotContain(expiry, vacuum);
        assertThat(reader.latestTerminalAttempts(table.tableId(), Set.of(MaintenanceOperation.EXPIRE_SNAPSHOTS,
                MaintenanceOperation.COMPACT, MaintenanceOperation.VACUUM, MaintenanceOperation.REWRITE_MANIFESTS)))
                .containsExactlyInAnyOrderEntriesOf(Map.of(MaintenanceOperation.EXPIRE_SNAPSHOTS, expiry.finishedAt(),
                        MaintenanceOperation.COMPACT, compact.finishedAt(),
                        MaintenanceOperation.VACUUM, vacuum.finishedAt()));
        var service = new TableControlMaintenanceService(reader);
        assertThat(service.latestTerminalAttempts(table.tableId(), Set.of(MaintenanceOperation.COMPACT,
                MaintenanceOperation.OPTIMIZE, MaintenanceOperation.REMOVE_ORPHAN_FILES,
                MaintenanceOperation.EXPIRE_SNAPSHOTS)))
                .containsExactlyInAnyOrderEntriesOf(Map.of(
                        MaintenanceOperation.COMPACT, compact.finishedAt(),
                        MaintenanceOperation.OPTIMIZE, compact.finishedAt(),
                        MaintenanceOperation.REMOVE_ORPHAN_FILES, vacuum.finishedAt(),
                        MaintenanceOperation.EXPIRE_SNAPSHOTS, expiry.finishedAt()));
        assertThat(reader.latestTerminalAttempts(table.tableId(), Set.of())).isEmpty();
        assertThat(reader.latestTerminalAttempts(UUID.randomUUID(), Set.of(MaintenanceOperation.COMPACT))).isEmpty();
    }

    private static TableMaintenanceRun complete(JdbcTableControlMaintenanceStore store, TableControlRecord table,
            MaintenanceOperation operation, Instant started, Instant finished, MaintenanceRunState state) {
        var running = TableMaintenanceRun.running(table, operation, "MANUAL", "v1", "alice", started);
        store.createRun(running);
        var terminal = running.finished(state, "v1", Map.of(), finished);
        return store.applyTerminalTransition(new MaintenanceRunTransition(running, terminal)).run();
    }

    @Test
    void pendingWorkerCompactionIsUniqueAndIndependentOfNewerHistory() {
        UUID tableId = UUID.randomUUID();
        var table = record(tableId, "orders");
        var original = TableMaintenanceRun.running(table, MaintenanceOperation.COMPACT, "MANUAL", "v1",
                "alice", NOW, Map.of("compaction_execution", "WORKER", "maintenance_tenant", "tenant-a"));
        store.createRun(original);
        var other = TableMaintenanceRun.running(table, MaintenanceOperation.OPTIMIZE, "MANUAL", "v1",
                "alice", NOW.plusSeconds(1),
                Map.of("compaction_execution", "WORKER", "maintenance_tenant", "tenant-a"));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> store.createRun(other))
                .isInstanceOf(org.pangrova.table.api.exception.TableControlException.class);
        var skipped = TableMaintenanceRun.running(table, MaintenanceOperation.OPTIMIZE,
                "MANUAL", "v1", "bob", NOW.plusSeconds(2));
        store.createRun(skipped);
        store.applyTerminalTransition(new MaintenanceRunTransition(skipped,
                skipped.finished(MaintenanceRunState.SKIPPED, "", Map.of(), NOW.plusSeconds(3))));

        var reopened = new JdbcTableControlMaintenanceStore(dataSource);
        assertThat(reopened.findPendingWorkerCompaction(tableId)).contains(original);
        assertThat(reopened.findRun(original.runId())).contains(original);
        assertThat(reopened.findLatestWorkerCompaction(tableId, "tenant-a")).contains(original);
        reopened.applyTerminalTransition(new MaintenanceRunTransition(original,
                original.finished(MaintenanceRunState.SKIPPED, "v1", Map.of(), NOW.plusSeconds(4))));
        assertThat(reopened.findPendingWorkerCompaction(tableId)).isEmpty();
        reopened.createRun(other);
        assertThat(reopened.findPendingWorkerCompaction(tableId)).contains(other);
        assertThat(reopened.findLatestWorkerCompaction(tableId, "tenant-a")).contains(other);
    }

    @Test
    void originalTerminalReceiptAndAdmissionAreImmutable() {
        JdbcMaintenanceRunContract.exactTerminalReceipt(dataSource);
    }

    @Test
    void independentStoresOnlySettleOneTerminalOutcome() throws Exception {
        JdbcMaintenanceRunContract.concurrentTerminalWriter(dataSource);
    }

    @Test
    void unknownCommitAcknowledgementUsesReadOnlyReconciliation() {
        JdbcMaintenanceRunContract.commitAcknowledgementLoss(dataSource);
    }

    private static TableControlRecord record(UUID tableId, String table) {
        return TableControlRecord.builder()
                .tableId(tableId)
                .name("cat", "db", table)
                .format("ICEBERG")
                .formatTableUuid("uuid-" + table)
                .ownershipMode(OwnershipMode.MANAGED)
                .state(TableControlState.ACTIVE)
                .provenance(TableControlProvenance.CREATED)
                .metadataRevision(1)
                .createdAt(NOW)
                .updatedAt(NOW)
                .build();
    }
}

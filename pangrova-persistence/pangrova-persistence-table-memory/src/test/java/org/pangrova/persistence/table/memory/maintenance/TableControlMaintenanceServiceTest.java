package org.pangrova.persistence.table.memory.maintenance;

import org.pangrova.table.maintenance.TableControlMaintenanceService;

import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.table.api.enums.TableControlProvenance;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.TableMaintenancePolicy;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.maintenance.MaintenanceRunTransition;
import org.pangrova.table.api.exception.TableControlException;

import org.junit.jupiter.api.Test;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TableControlMaintenanceServiceTest {

    private static final Instant NOW = Instant.parse("2026-05-01T00:00:00Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

    private final InMemoryTableControlMaintenanceStore store =
            new InMemoryTableControlMaintenanceStore();
    private final TableControlMaintenanceService service =
            new TableControlMaintenanceService(store, CLOCK);

    @Test
    void linkedTablesStartWithoutMaintenanceRights() {
        TableMaintenancePolicy policy = service.policyFor(record(OwnershipMode.LINKED));

        assertThat(policy.enabledOperations()).isEmpty();
        assertThat(policy.requireStableExternalVersion()).isTrue();
        assertThat(policy.allows(MaintenanceOperation.COMPACT)).isFalse();
        assertThat(policy.orphanFileAge())
                .isGreaterThanOrEqualTo(TableMaintenancePolicy.MIN_ORPHAN_FILE_AGE);
    }

    @Test
    void managedTablesStartWithCompactionAndCleanup() {
        TableMaintenancePolicy policy = service.policyFor(record(OwnershipMode.MANAGED));

        assertThat(policy.allows(MaintenanceOperation.COMPACT)).isTrue();
        assertThat(policy.allows(MaintenanceOperation.OPTIMIZE)).isTrue();
        assertThat(policy.allows(MaintenanceOperation.VACUUM)).isTrue();
        assertThat(policy.requireStableExternalVersion()).isFalse();
        assertThat(policy.retainLast()).isGreaterThan(1);
    }

    @Test
    void adoptionPropertiesConfigureOperationsAndLimits() {
        TableControlRecord linked = record(OwnershipMode.LINKED);

        TableMaintenancePolicy policy = service.applyAdoptionProperties(linked,
                Map.of("maintenance_operations", "COMPACT, EXPIRE_SNAPSHOTS",
                        "retain_last", "5",
                        "orphan_file_age_hours", "48",
                        "snapshot_retention_hours", "72"),
                "alice");

        assertThat(policy.enabledOperations()).containsExactlyInAnyOrder(
                MaintenanceOperation.COMPACT, MaintenanceOperation.EXPIRE_SNAPSHOTS);
        assertThat(policy.retainLast()).isEqualTo(5);
        assertThat(policy.orphanFileAge()).isEqualTo(Duration.ofHours(48));
        assertThat(policy.snapshotRetention()).isEqualTo(Duration.ofHours(72));
        assertThat(policy.updatedBy()).isEqualTo("alice");
        assertThat(policy.updatedAt()).isEqualTo(NOW);
        assertThat(store.findPolicy(linked.tableId())).contains(policy);
    }

    @Test
    void adoptionRejectsUnknownPropertyInsteadOfIgnoringIt() {
        assertThatThrownBy(() -> service.applyAdoptionProperties(
                record(OwnershipMode.LINKED), Map.of("maintenance_op", "COMPACT"), "alice"))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("unknown maintenance property");
    }

    @Test
    void adoptionRejectsUnknownOperation() {
        assertThatThrownBy(() -> service.applyAdoptionProperties(
                record(OwnershipMode.LINKED),
                Map.of("maintenance_operations", "COMPACT,DROP_TABLE"), "alice"))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("unknown maintenance operation");
    }

    @Test
    void adoptionCannotDisableTheActiveWriterGuardForLinkedTables() {
        assertThatThrownBy(() -> service.applyAdoptionProperties(
                record(OwnershipMode.LINKED),
                Map.of("maintenance_operations", "COMPACT",
                        "active_writer_guard", "false"), "alice"))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("active-writer guard");
    }

    @Test
    void unsafeRetentionIsRejectedBeforeItCanBeStored() {
        assertThatThrownBy(() -> new TableMaintenancePolicy(UUID.randomUUID(),
                Set.of(MaintenanceOperation.COMPACT), 10, Duration.ofHours(12),
                Duration.ofDays(7), true, "alice", NOW))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("orphanFileAge");
        assertThatThrownBy(() -> new TableMaintenancePolicy(UUID.randomUUID(),
                Set.of(MaintenanceOperation.COMPACT), 10, Duration.ofDays(3),
                Duration.ofHours(12), true, "alice", NOW))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("snapshotRetention");
    }

    @Test
    void runLifecyclePersistsTheTerminalState() {
        TableControlRecord record = record(OwnershipMode.LINKED);
        TableMaintenanceRun run = service.beginRun(record, MaintenanceOperation.COMPACT,
                "MANUAL", "v1", "alice");

        assertThat(run.state()).isEqualTo(MaintenanceRunState.RUNNING);
        service.finishRun(run, MaintenanceRunState.SKIPPED, "v1",
                Map.of("reason", "external writer"));

        TableMaintenanceRun reloaded = service.listRuns(record.tableId(), 10).get(0);
        assertThat(reloaded.runId()).isEqualTo(run.runId());
        assertThat(reloaded.state()).isEqualTo(MaintenanceRunState.SKIPPED);
        assertThat(reloaded.versionBefore()).isEqualTo("v1");
        assertThat(reloaded.details()).containsEntry("reason", "external writer");
        assertThat(reloaded.finishedAt()).isEqualTo(NOW);
    }

    @Test
    void firstTerminalReceiptSurvivesReplayAndConflictingSettlement() {
        TableControlRecord table = record(OwnershipMode.MANAGED);
        TableMaintenanceRun run = service.beginRun(table, MaintenanceOperation.COMPACT,
                "MANUAL", "v1", "alice", Map.of("admission", "original"));
        var terminal = run.finished(MaintenanceRunState.SUCCEEDED, "v2", Map.of("rows", "1"), NOW.plusSeconds(1));
        var applied = store.applyTerminalTransition(new MaintenanceRunTransition(run, terminal));
        assertThat(applied.disposition()).isEqualTo(MaintenanceRunTransition.Disposition.APPLIED);
        assertThat(applied.run().details()).containsEntry("admission", "original");
        assertThatThrownBy(() -> store.createRun(run)).isInstanceOf(TableControlException.class);

        var replay = store.applyTerminalTransition(new MaintenanceRunTransition(run,
                run.finished(MaintenanceRunState.SUCCEEDED, "v2", Map.of("rows", "1"), NOW.plusSeconds(2))));
        assertThat(replay.disposition()).isEqualTo(MaintenanceRunTransition.Disposition.REPLAYED);
        assertThat(replay.run()).isEqualTo(terminal);
        assertThatThrownBy(() -> service.finishRun(run, MaintenanceRunState.FAILED, "", Map.of("reason", "later")))
                .isInstanceOf(TableControlException.class);
        assertThat(service.listRuns(table.tableId(), 10)).containsExactly(terminal);
        assertThatThrownBy(() -> terminal.finished(MaintenanceRunState.FAILED, "", Map.of(), NOW.plusSeconds(3)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void exactAdmissionDetailsAndTerminalEvidenceCannotBeReplaced() {
        TableControlRecord table = record(OwnershipMode.MANAGED);
        TableMaintenanceRun run = service.beginRun(table, MaintenanceOperation.COMPACT,
                "MANUAL", "v1", "alice", Map.of("admission", "original"));
        assertThatThrownBy(() -> run.finished(MaintenanceRunState.SUCCEEDED, "v2",
                Map.of("admission", "different"), NOW.plusSeconds(1))).isInstanceOf(IllegalArgumentException.class);
        var other = new TableMaintenanceRun(run.runId(), run.tableId(), run.operation(), run.mode(),
                MaintenanceRunState.RUNNING, run.versionBefore(), "", Map.of("admission", "different"),
                run.actor(), run.startedAt(), null);
        assertThatThrownBy(() -> store.applyTerminalTransition(new MaintenanceRunTransition(other,
                other.finished(MaintenanceRunState.SUCCEEDED, "v2", Map.of(), NOW.plusSeconds(1)))))
                .isInstanceOf(TableControlException.class);
        assertThat(service.listRuns(table.tableId(), 10)).containsExactly(run);
    }

    @Test
    void concurrentMemorySettlementHasExactlyOneTerminalWriter() throws Exception {
        TableControlRecord table = record(OwnershipMode.MANAGED);
        TableMaintenanceRun run = service.beginRun(table, MaintenanceOperation.COMPACT, "MANUAL", "v1", "alice");
        var first = new MaintenanceRunTransition(run, run.finished(MaintenanceRunState.SUCCEEDED, "v2",
                Map.of("rows", "1"), NOW.plusSeconds(1)));
        var second = new MaintenanceRunTransition(run, run.finished(MaintenanceRunState.FAILED, "",
                Map.of("reason", "failure"), NOW.plusSeconds(2)));
        CountDownLatch start = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var left = executor.submit(() -> settleAfter(start, first));
            var right = executor.submit(() -> settleAfter(start, second));
            start.countDown();
            var leftApplied = left.get(5, TimeUnit.SECONDS);
            var rightApplied = right.get(5, TimeUnit.SECONDS);
            assertThat(leftApplied ^ rightApplied).isTrue();
            assertThat(service.listRuns(table.tableId(), 10))
                    .containsExactly(leftApplied ? first.terminal() : second.terminal());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void acknowledgedTransitionMustMatchExactAppliedReceipt() {
        TableMaintenanceRun run = service.beginRun(record(OwnershipMode.MANAGED),
                MaintenanceOperation.COMPACT, "MANUAL", "v1", "alice");
        var earlier = run.finished(MaintenanceRunState.SUCCEEDED, "v2",
                Map.of("rows", "1"), NOW.plusSeconds(1));
        var proposal = new MaintenanceRunTransition(run, run.finished(MaintenanceRunState.SUCCEEDED,
                "v2", Map.of("rows", "1"), NOW.plusSeconds(2)));

        assertThat(proposal.requireConfirmedReceipt(new MaintenanceRunTransition.Settlement(
                MaintenanceRunTransition.Disposition.APPLIED, proposal.terminal())))
                .isEqualTo(proposal.terminal());
        assertThatThrownBy(() -> proposal.requireConfirmedReceipt(new MaintenanceRunTransition.Settlement(
                MaintenanceRunTransition.Disposition.APPLIED, earlier)))
                .isInstanceOf(TableControlException.class).hasMessageContaining("does not match transition");
        assertThat(proposal.requireConfirmedReceipt(new MaintenanceRunTransition.Settlement(
                MaintenanceRunTransition.Disposition.REPLAYED, earlier))).isEqualTo(earlier);
    }

    @Test
    void acknowledgedReplayMustMatchTerminalEvidence() {
        TableMaintenanceRun run = service.beginRun(record(OwnershipMode.MANAGED),
                MaintenanceOperation.COMPACT, "MANUAL", "v1", "alice");
        var proposal = new MaintenanceRunTransition(run, run.finished(MaintenanceRunState.SUCCEEDED,
                "v2", Map.of("rows", "1"), NOW.plusSeconds(2)));
        var differentEvidence = run.finished(MaintenanceRunState.SUCCEEDED,
                "v2", Map.of("rows", "2"), NOW.plusSeconds(1));
        assertThatThrownBy(() -> proposal.requireConfirmedReceipt(new MaintenanceRunTransition.Settlement(
                MaintenanceRunTransition.Disposition.REPLAYED, differentEvidence)))
                .isInstanceOf(TableControlException.class).hasMessageContaining("does not match transition");
        assertThatThrownBy(() -> proposal.requireConfirmedReceipt(null))
                .isInstanceOf(TableControlException.class).hasMessageContaining("does not match transition");
    }

    private boolean settleAfter(CountDownLatch start, MaintenanceRunTransition transition) throws Exception {
        if (!start.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("Test start was not signalled");
        try {
            return store.applyTerminalTransition(transition).disposition() == MaintenanceRunTransition.Disposition.APPLIED;
        } catch (TableControlException rejected) {
            return false;
        }
    }

    private static TableControlRecord record(OwnershipMode mode) {
        return TableControlRecord.builder()
                .tableId(UUID.randomUUID())
                .name("cat", "db", "orders")
                .format("ICEBERG")
                .formatTableUuid("uuid-orders")
                .ownershipMode(mode)
                .state(TableControlState.ACTIVE)
                .provenance(mode == OwnershipMode.LINKED
                        ? TableControlProvenance.ADOPTED : TableControlProvenance.CREATED)
                .metadataRevision(1)
                .createdAt(NOW)
                .updatedAt(NOW)
                .build();
    }
}

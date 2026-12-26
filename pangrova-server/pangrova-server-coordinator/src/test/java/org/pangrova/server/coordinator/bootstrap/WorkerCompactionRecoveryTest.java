package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcCompactionPageAuthority;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcTableControlMaintenanceStore;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.maintenance.WorkerCompactionStatus;
import org.pangrova.table.maintenance.TableControlMaintenanceService;
import org.pangrova.persistence.workflow.api.maintenance.PaimonCompactionRecoveryRetirement;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.table.api.enums.ExecutionState;

/** Real backend lifecycle for metadata-only plans with no physical dispatch, not SDK qualification. */
@Tag("integration")
class WorkerCompactionRecoveryTest extends ContainerTestBase {
    private static final Duration LEASE = Duration.ofMinutes(5);
    private static final String TENANT = "test-tenant";

    @Test
    void reopensRetiredRunAndAdmitsFreshWorkAfterOriginalLeaseEnds() throws Exception {
        verifyUnissuedRecovery(MigratedPostgres.create());
    }

    @Test
    void retiresPlannedPageWithoutWorkerDispatchAfterOriginalExecutionAndLeaseEnd() throws Exception {
        verifyPlannedRecovery(MigratedPostgres.create());
    }

    @Test
    void successorClosesExactMetadataOnlyPlanAndUsesExistingExecutionRetirement() throws Exception {
        verifySuccessorClosure(MigratedPostgres.create());
    }

    @Test
    void replacementCannotConsumeAnEarlierSuccessorsConfirmedDrain() throws Exception {
        verifySuccessorClosure(MigratedPostgres.create(), true);
    }

    @Test
    void preservesSettledNoRewriteCandidateForItsFormatDecision() throws Exception {
        verifySettledNoRewriteStillPending(MigratedPostgres.create());
    }

    @Test
    void replacedTableLeaseFencesPlanWritesEvenWhenTheExecutionIsStillLive() throws Exception {
        var db = MigratedPostgres.create();
        var original = begin(db, UUID.randomUUID());
        var issued = issuePage(db, original, true);
        releaseLease(db, original);
        var replacement = new JdbcDistributedLease(db).tryAcquire("table-maintenance:" + original.run().tableId(),
                "successor", LEASE).orElseThrow();
        assertThat(replacement.epoch()).isGreaterThan(original.source().epoch());
        var pages = new JdbcCompactionPageAuthority(db);
        assertThatThrownBy(() -> pages.issue(issued.page()))
                .isInstanceOf(org.pangrova.table.api.exception.TableControlException.class);
        assertThatThrownBy(() -> pages.settleAfterDrains(issued, List.of()))
                .isInstanceOf(org.pangrova.table.api.exception.TableControlException.class);
        assertThat(pages.load(issued.page().cursor()).orElseThrow().settled()).isEmpty();
    }

    static void verifyUnissuedRecovery(DataSource db) {
        var tableId = UUID.randomUUID();
        var previous = begin(db, tableId);
        var restarted = new TableControlMaintenanceService(new JdbcTableControlMaintenanceStore(db));
        assertThat(restarted.recoverUnissuedWorkerCompaction(previous.run())).isEmpty();
        var original = status(restarted, previous);
        assertThat(original.observation().orElseThrow().executionState())
                .isEqualTo(ExecutionState.ORIGINAL_ACTIVE);
        assertThat(original.observation().orElseThrow().originalLeaseLive()).contains(true);
        assertThat(original.observation().orElseThrow().latestPage()).isEmpty();

        retireExecution(db, previous);
        assertThat(restarted.recoverUnissuedWorkerCompaction(previous.run())).isEmpty();
        releaseLease(db, previous);

        var recovered = restarted.recoverUnissuedWorkerCompaction(previous.run()).orElseThrow();
        assertThat(recovered.state()).isEqualTo(MaintenanceRunState.FAILED);
        assertThat(recovered.versionAfter()).isEmpty();
        assertThat(recovered.details()).containsAllEntriesOf(previous.run().details())
                .containsEntry("compaction_recovery", "RETIRED_BEFORE_FIRST_PAGE");
        assertThat(restarted.confirmedTerminal(previous.run())).contains(recovered);
        assertThat(restarted.findPendingWorkerCompaction(tableId)).isEmpty();
        var observed = status(restarted, previous);
        assertThat(observed.run()).isEqualTo(recovered);
        assertThat(observed.recoveryDisposition()).contains("RETIRED_BEFORE_FIRST_PAGE");
        assertThat(observed.observation().orElseThrow().executionState())
                .isEqualTo(ExecutionState.RETIRED);
        assertThat(observed.observation().orElseThrow().originalLeaseLive()).contains(false);
        assertThat(observed.observation().orElseThrow().latestPage()).isEmpty();

        var replacement = begin(db, tableId);
        assertThat(replacement.run().runId()).isNotEqualTo(previous.run().runId());
        assertThat(replacement.source().epoch()).isGreaterThan(previous.source().epoch());
        assertThat(restarted.requireRun(previous.run().runId())).isEqualTo(recovered);
        retireExecution(db, replacement);
        releaseLease(db, replacement);
        assertThat(restarted.recoverUnissuedWorkerCompaction(replacement.run())).isPresent();
    }

    static void verifyPlannedRecovery(DataSource db) {
        var previous = begin(db, UUID.randomUUID());
        var page = issuePage(db, previous, false).page();
        retireExecution(db, previous);
        var restarted = new TableControlMaintenanceService(new JdbcTableControlMaintenanceStore(db));
        assertThat(restarted.recoverUnissuedWorkerCompaction(previous.run())).isEmpty();
        releaseLease(db, previous);
        var recovered = restarted.recoverUnissuedWorkerCompaction(previous.run()).orElseThrow();
        assertThat(recovered.state()).isEqualTo(MaintenanceRunState.FAILED);
        assertThat(recovered.versionAfter()).isEmpty();
        assertThat(recovered.details()).containsAllEntriesOf(previous.run().details())
                .containsEntry("compaction_recovery", "RETIRED_BEFORE_FIRST_WORKER");
        assertThat(new JdbcCompactionPageAuthority(db).load(page.cursor()).orElseThrow().settled()).isEmpty();
        var observed = status(restarted, previous);
        assertThat(observed.run()).isEqualTo(recovered);
        assertThat(observed.recoveryDisposition()).contains("RETIRED_BEFORE_FIRST_WORKER");
        assertThat(observed.observation().orElseThrow().executionState())
                .isEqualTo(ExecutionState.RETIRED);
        assertThat(observed.observation().orElseThrow().latestPage())
                .contains(new WorkerCompactionStatus.Page(0, 1, 0, 0, 0, false));
        assertThat(restarted.findPendingWorkerCompaction(previous.run().tableId())).isEmpty();
        assertThat(restarted.findWorkerCompactionStatus(previous.run().tableId(), TENANT, Optional.empty()))
                .contains(observed);
    }

    static void verifySuccessorClosure(DataSource db) {
        verifySuccessorClosure(db, false);
    }

    static void verifySuccessorClosure(DataSource db, boolean replaceBeforeRetirement) {
        var previous = begin(db, UUID.randomUUID());
        var page = issuePage(db, previous, false).page();
        var anchors = new JdbcExecutionAnchorStore(db);
        assertThat(anchors.yield(previous.anchor())).isTrue();
        var successor = new JdbcExecutionAnchorStore(db).claimExpired("successor", UUID.randomUUID().toString(),
                LEASE, 256).stream().filter(claim -> claim.executionId().equals(previous.anchor().executionId()))
                .findFirst().orElseThrow();
        PaimonCompactionRecoveryRetirement retirement =
                new org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCompactionRecoveryRetirement(db);
        // The original lease is still live, but its execution grant was replaced.
        assertThatThrownBy(() -> new JdbcCompactionPageAuthority(db).issue(page))
                .isInstanceOf(org.pangrova.table.api.exception.TableControlException.class);
        // The actual HA successor exists, but the original physical ownership lease must first end.
        assertThat(retirement.confirmUnstarted(successor)).isFalse();
        releaseLease(db, previous);
        assertThat(retirement.confirmUnstarted(successor)).isTrue();
        var history = new TableControlMaintenanceService(new JdbcTableControlMaintenanceStore(db));
        var terminal = history.requireRun(previous.run().runId());
        assertThat(terminal.state()).isEqualTo(MaintenanceRunState.FAILED);
        assertThat(terminal.details()).containsEntry("compaction_recovery", "RETIRED_BEFORE_FIRST_WORKER");
        assertThat(retirement.confirmUnstarted(successor)).isTrue();
        assertThat(history.requireRun(previous.run().runId())).isEqualTo(terminal);
        assertThat(anchors.isQueryRetired(successor.executionId())).isFalse();
        var retiringGrant = successor;
        if (replaceBeforeRetirement) {
            // The format decision committed, but its owner did not retire the anchor.
            assertThat(anchors.yield(successor)).isTrue();
            retiringGrant = new JdbcExecutionAnchorStore(db)
                    .claimExpired("replacement", UUID.randomUUID().toString(), LEASE, 256).stream()
                    .filter(claim -> claim.executionId().equals(successor.executionId())).findFirst().orElseThrow();
            assertThat(retiringGrant.fencingToken()).isGreaterThan(successor.fencingToken());
            assertThat(anchors.releaseDrainedQuery(successor, false)).isFalse();
            assertThat(retirement.confirmUnstarted(successor)).isFalse();
            assertThat(anchors.releaseDrainedQuery(retiringGrant, false)).isFalse();
            assertThat(history.requireRun(previous.run().runId())).isEqualTo(terminal);
            assertThat(retirement.confirmUnstarted(retiringGrant)).isTrue();
            assertThat(history.requireRun(previous.run().runId())).isEqualTo(terminal);
        }
        assertThat(anchors.releaseDrainedQuery(retiringGrant, false)).isTrue();
        assertThat(anchors.isQueryRetired(successor.executionId())).isTrue();
        assertThat(new JdbcCompactionPageAuthority(db).load(page.cursor()).orElseThrow().settled()).isEmpty();
        var replacement = begin(db, previous.run().tableId());
        assertThat(replacement.source().epoch()).isGreaterThan(previous.source().epoch());
        retireExecution(db, replacement);
        releaseLease(db, replacement);
        assertThat(history.recoverUnissuedWorkerCompaction(replacement.run())).isPresent();
    }

    static void verifySettledNoRewriteStillPending(DataSource db) {
        var previous = begin(db, UUID.randomUUID());
        var issued = issuePage(db, previous, true);
        var pages = new JdbcCompactionPageAuthority(db);
        assertThat(pages.settleAfterDrains(issued, List.of()).settled()).contains(List.of());
        retireExecution(db, previous);
        releaseLease(db, previous);
        var history = new TableControlMaintenanceService(new JdbcTableControlMaintenanceStore(db));
        assertThat(history.recoverUnissuedWorkerCompaction(previous.run())).isEmpty();
        assertThat(history.requireRun(previous.run().runId())).isEqualTo(previous.run());
        assertThat(pages.load(issued.page().cursor()).orElseThrow().settled()).contains(List.of());
    }

    private static org.pangrova.table.api.maintenance.CompactionPageAuthority.Issued issuePage(
            DataSource db, Admission previous, boolean empty) {
        var plan = new CompactionPlan(previous.source(),
                new TableIdentity("fixture", "physical-id", "/tmp/fixture", "schema"),
                new TableVersionToken("fixture", "1"), "a".repeat(64),
                new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096));
        var group = new CompactionPlan.Group(0,
                new CompactionPlan.Scope("b".repeat(64), "c".repeat(64), java.util.OptionalInt.of(0)),
                "d".repeat(64), "input-inventory", 1, 10, 4096);
        var page = new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan),
                empty ? List.of() : List.of(group), Optional.empty());
        return new JdbcCompactionPageAuthority(db).issue(page).issued();
    }

    private static WorkerCompactionStatus status(TableControlMaintenanceService history, Admission admitted) {
        return history.findWorkerCompactionStatus(admitted.run().tableId(), TENANT,
                Optional.of(admitted.run().runId())).orElseThrow();
    }

    record Admission(TableMaintenanceRun run, ConnectorMaintenanceRun source,
            org.pangrova.execution.api.ownership.ExecutionAnchor anchor) {}

    private static Admission begin(DataSource db, UUID tableId) {
        UUID runId = UUID.randomUUID();
        String holder = "coordinator:" + runId;
        var anchor = new JdbcExecutionAnchorStore(db).tryAcquireQuery(runId.toString(), "coordinator",
                UUID.randomUUID().toString(), LEASE, TENANT).orElseThrow().anchor();
        var lease = new JdbcDistributedLease(db).tryAcquire("table-maintenance:" + tableId, holder, LEASE)
                .orElseThrow();
        String version = new TableVersionToken("fixture", "1").token();
        var source = new ConnectorMaintenanceRun(tableId, runId, holder, lease.epoch(), version);
        var details = new java.util.HashMap<>(ConnectorMaintenanceRun.admission(TENANT, holder, lease.epoch()));
        details.put("compaction_execution", "WORKER");
        details.put("compaction_owner_id", anchor.ownerId());
        details.put("compaction_owner_incarnation", anchor.ownerIncarnation());
        details.put("compaction_execution_fence", Long.toString(anchor.fencingToken()));
        details.put("compaction_deadline_ms", Long.toString(anchor.expiresAt().toEpochMilli()));
        var run = new TableMaintenanceRun(runId, tableId, MaintenanceOperation.COMPACT, "MANUAL",
                MaintenanceRunState.RUNNING, version, "", Map.copyOf(details), "operator", Instant.now(), null);
        new JdbcTableControlMaintenanceStore(db).createRun(run);
        return new Admission(run, source, anchor);
    }

    private static void retireExecution(DataSource db, Admission previous) {
        var original = new JdbcExecutionAnchorStore(db);
        assertThat(original.yield(previous.anchor())).isTrue();
        var history = new TableControlMaintenanceService(new JdbcTableControlMaintenanceStore(db));
        assertThat(status(history, previous).observation().orElseThrow().executionState())
                .isEqualTo(ExecutionState.EXPIRED);
        var restarted = new JdbcExecutionAnchorStore(db);
        var claim = restarted.claimExpired("successor", UUID.randomUUID().toString(), LEASE, 256).stream()
                .filter(anchor -> anchor.executionId().equals(previous.run().runId().toString()))
                .findFirst().orElseThrow();
        assertThat(status(history, previous).observation().orElseThrow().executionState())
                .isEqualTo(ExecutionState.RECOVERY_ACTIVE);
        assertThat(restarted.release(claim)).isTrue();
        assertThat(restarted.isQueryRetired(claim.executionId())).isTrue();
    }

    private static void releaseLease(DataSource db, Admission previous) {
        var lease = new JdbcDistributedLease(db);
        assertThat(lease.release("table-maintenance:" + previous.run().tableId(),
                previous.source().holder(), previous.source().epoch())).isTrue();
    }
}

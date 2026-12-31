package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunAdmission;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.table.api.enums.ExecutionState;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.CompactionPageAuthority.Issued;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.maintenance.WorkerCompactionStatus;
import org.pangrova.table.maintenance.TableControlMaintenanceService;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual maintenance, leadership and execution cuts with a versioned page object provider. */
@Tag("integration")
class WorkerCompactionRecoveryTest {
    private static final Duration LEASE = Duration.ofSeconds(60);
    private static final String TENANT = "tenant-a";
    private static final String OWNER = "coordinator-1";
    private static final String NEXT = "coordinator-2";
    private static final String LAST = "coordinator-3";
    private static final CompactionPlan.Budget BUDGET = new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096);
    private MetaElectionFixture cluster;
    private ProcessIncarnationStore ledger;
    private MetaLeadershipLease leases;
    private MetaCompactionPages pages;

    @BeforeEach
    void start(@TempDir Path directory) throws Exception {
        Path root = directory.resolve("writer");
        ledger = ProcessIncarnationStore.open(root);
        cluster = new MetaElectionFixture(directory, ledger.identity());
        var runtime = cluster.runtime(OWNER);
        leases = MetaLeadershipLease.tables(budget -> runtime.executionAnchorAuthority(8, budget));
        var provider = new CoordinatorMetaRuntimeTlsTest.FrameObjectProvider();
        var objects = new MetaSourceObjects(LiveMetaQueryHost.FRAMES, provider);
        pages = new MetaCompactionPages(runtime, new TaskWindowObjects(objects.location(), provider),
                objects, root, (group, attempt) -> { throw new AssertionError("Unissued Worker queried"); },
                IcebergCompactionObservation.none());
    }

    @AfterEach
    void close() throws Exception {
        try {
            if (cluster != null) cluster.close();
        } finally {
            if (ledger != null) ledger.closeAfterDrain(() -> {});
        }
    }

    @Test
    void reopensRetiredRunAndAdmitsFreshWorkAfterOriginalLeaseEnds() {
        var original = begin(UUID.randomUUID());
        var status = status(original);
        assertThat(status.observation().orElseThrow().originalLeaseLive()).contains(true);
        assertThat(status.observation().orElseThrow().latestPage()).isEmpty();
        assertThat(status.observation().orElseThrow().executionState()).isEqualTo(ExecutionState.ORIGINAL_ACTIVE);
        var reader = store(NEXT);
        assertThat(reader.recoverUnissuedWorkerCompaction(original.run())).isEmpty();
        var successor = replace(original);
        assertThat(reader.recoverUnissuedWorkerCompaction(original.run())).isEmpty();
        release(original);
        var closed = reader.recoverUnissuedWorkerCompaction(original.run()).orElseThrow();
        assertThat(closed.details()).containsAllEntriesOf(original.run().details());
        assertThat(closed.state()).isEqualTo(MaintenanceRunState.FAILED);
        assertThat(closed.versionAfter()).isEmpty();
        assertThat(new TableControlMaintenanceService(reader).confirmedTerminal(original.run())).contains(closed);
        assertThat(reader.findPendingWorkerCompaction(original.run().tableId())).isEmpty();
        assertThat(cluster.anchors(NEXT).releaseDrainedQuery(successor, false)).isTrue();
        var retired = status(original);
        assertThat(retired.run()).isEqualTo(closed);
        assertThat(retired.recoveryDisposition()).contains("RETIRED_BEFORE_FIRST_PAGE");
        assertThat(retired.observation().orElseThrow().executionState()).isEqualTo(ExecutionState.RETIRED);
        assertThat(retired.observation().orElseThrow().originalLeaseLive()).contains(false);
        assertThat(retired.observation().orElseThrow().latestPage()).isEmpty();
        var next = begin(original.run().tableId());
        assertThat(next.run().runId()).isNotEqualTo(original.run().runId());
        assertThat(next.source().epoch()).isGreaterThan(original.source().epoch());
        assertThat(status(original)).isEqualTo(retired);
        var grant = replace(next);
        release(next);
        assertThat(reader.recoverUnissued(next.run(), grant)).isPresent();
        assertThat(cluster.anchors(NEXT).releaseDrainedQuery(grant, false)).isTrue();
    }

    @Test
    void retiresPlannedPageWithoutWorkerDispatchAfterOriginalExecutionAndLeaseEnd() {
        closure(false);
    }

    @Test
    void replacementCannotConsumeAnEarlierSuccessorsConfirmedDrain() {
        closure(true);
    }

    private void closure(boolean replaced) {
        var original = begin(UUID.randomUUID());
        var page = issue(original, false).page();
        var successor = replace(original);
        assertThatThrownBy(() -> pages.issue(page)).isInstanceOf(IllegalStateException.class);
        assertThat(store(NEXT).recoverUnissued(original.run(), successor)).isEmpty();
        release(original);
        var terminal = store(NEXT).recoverUnissued(original.run(), successor).orElseThrow();
        assertThat(terminal.details()).containsAllEntriesOf(original.run().details());
        assertThat(terminal.state()).isEqualTo(MaintenanceRunState.FAILED);
        assertThat(terminal.versionAfter()).isEmpty();
        assertThat(store(NEXT).recoverUnissued(terminal, successor)).contains(terminal);
        assertThat(cluster.anchors(NEXT).isQueryRetired(successor.executionId())).isFalse();
        if (replaced) {
            assertThat(cluster.anchors(NEXT).yield(successor)).isTrue();
            var finalGrant = claim(LAST, "incarnation-3", original);
            assertThat(finalGrant.fencingToken()).isGreaterThan(successor.fencingToken());
            assertThat(cluster.anchors(NEXT).releaseDrainedQuery(successor, false)).isFalse();
            assertThat(cluster.anchors(LAST).releaseDrainedQuery(finalGrant, false)).isFalse();
            assertThat(store(LAST).recoverUnissued(terminal, successor)).isEmpty();
            assertThat(store(LAST).recoverUnissued(terminal, finalGrant)).contains(terminal);
            assertThat(cluster.anchors(LAST).releaseDrainedQuery(finalGrant, false)).isTrue();
        } else {
            assertThat(cluster.anchors(NEXT).releaseDrainedQuery(successor, false)).isTrue();
        }
        var observed = status(original);
        assertThat(observed.run()).isEqualTo(terminal);
        assertThat(observed.recoveryDisposition()).contains("RETIRED_BEFORE_FIRST_WORKER");
        assertThat(observed.observation().orElseThrow().executionState()).isEqualTo(ExecutionState.RETIRED);
        assertThat(observed.observation().orElseThrow().latestPage())
                .contains(new WorkerCompactionStatus.Page(0, 1, 0, 0, 0, false));
        assertThat(store(OWNER).findWorkerCompactionStatus(original.run().tableId(), TENANT, Optional.empty()))
                .contains(observed);
        assertThat(store(OWNER).findPendingWorkerCompaction(original.run().tableId())).isEmpty();
        assertThat(pages.load(page.cursor()).orElseThrow().settled()).isEmpty();
    }

    @Test
    void preservesSettledNoRewriteCandidateForItsFormatDecision() {
        var prior = begin(UUID.randomUUID());
        var issued = issue(prior, true);
        assertThat(pages.settleAfterDrains(issued, List.of()).settled()).contains(List.of());
        var successor = replace(prior);
        release(prior);
        assertThat(store(NEXT).recoverUnissued(prior.run(), successor)).isEmpty();
        assertThat(cluster.anchors(NEXT).releaseDrainedQuery(successor, false)).isFalse();
        assertThat(store(NEXT).findRun(prior.run().runId())).contains(prior.run());
        assertThat(pages.load(issued.page().cursor()).orElseThrow().settled()).contains(List.of());
    }

    @Test
    void replacedTableLeaseFencesPlanWritesEvenWhenTheExecutionIsStillLive() {
        var prior = begin(UUID.randomUUID());
        var issued = issue(prior, true);
        release(prior);
        var newer = leases.tryAcquire(key(prior), OWNER + ":" + UUID.randomUUID(), LEASE).orElseThrow();
        assertThat(newer.epoch()).isGreaterThan(prior.source().epoch());
        assertThat(cluster.anchors(OWNER).current(prior.anchor().executionId())).contains(prior.anchor());
        assertThatThrownBy(() -> pages.issue(issued.page())).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> pages.settleAfterDrains(issued, List.of())).isInstanceOf(IllegalStateException.class);
        assertThat(pages.load(issued.page().cursor()).orElseThrow().settled()).isEmpty();
    }

    private Issued issue(Admission original, boolean empty) {
        var plan = new CompactionPlan(original.source(),
                new TableIdentity("iceberg", "physical-id", "file:///warehouse/events", "schema"),
                new TableVersionToken("iceberg", "1"), "a".repeat(64), BUDGET);
        var group = new CompactionPlan.Group(0,
                new CompactionPlan.Scope("b".repeat(64), "c".repeat(64), OptionalInt.empty()),
                Sha256Digests.sha256Hex("input-inventory"), "input-inventory", 1, 10, 4096);
        var page = new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan),
                empty ? List.of() : List.of(group), Optional.empty());
        return pages.issue(page).issued();
    }

    private record Admission(TableMaintenanceRun run, ConnectorMaintenanceRun source, ExecutionAnchor anchor) {}

    private MetaTableMaintenanceStore store(String node) {
        return new MetaTableMaintenanceStore(cluster.runtime(node));
    }

    private Admission begin(UUID tableId) {
        var id = UUID.randomUUID();
        String holder = OWNER + ":" + id;
        var anchor = cluster.anchors(OWNER).tryAcquireLimitedQuery(id.toString(), OWNER,
                ledger.identity().incarnationId(), LEASE, TENANT, 8).orElseThrow().anchor();
        var lease = leases.tryAcquire("table-maintenance:" + tableId, holder, LEASE).orElseThrow();
        var source = new ConnectorMaintenanceRun(tableId, id, holder, lease.epoch(), "1");
        var admitted = new WorkerCompactionRunAdmission(BUDGET, anchor.expiresAt(), "a".repeat(64),
                "b".repeat(64), "c".repeat(64), OWNER, anchor.ownerIncarnation(), anchor.fencingToken());
        var run = new TableMaintenanceRun(id, tableId, MaintenanceOperation.COMPACT, "MANUAL",
                MaintenanceRunState.RUNNING, "1", "", admitted.details(TENANT, lease), "operator", Instant.now(), null);
        store(OWNER).createRun(run);
        return new Admission(run, source, anchor);
    }

    private WorkerCompactionStatus status(Admission admission) {
        var original = admission.run();
        return store(LAST).findWorkerCompactionStatus(original.tableId(), TENANT,
                Optional.of(original.runId())).orElseThrow();
    }

    private ExecutionAnchor replace(Admission previous) {
        assertThat(cluster.anchors(OWNER).yield(previous.anchor())).isTrue();
        assertThat(status(previous).observation().orElseThrow().executionState()).isEqualTo(ExecutionState.EXPIRED);
        var grant = claim(NEXT, "incarnation-2", previous);
        assertThat(status(previous).observation().orElseThrow().executionState())
                .isEqualTo(ExecutionState.RECOVERY_ACTIVE);
        assertThat(cluster.anchors(NEXT).releaseDrainedQuery(grant, false)).isFalse();
        return grant;
    }

    private ExecutionAnchor claim(String node, String incarnation, Admission previous) {
        return cluster.anchors(node).claimExpired(node, incarnation, LEASE, 8).stream()
                .filter(anchor -> anchor.executionId().equals(previous.anchor().executionId()))
                .findFirst().orElseThrow();
    }

    private static String key(Admission original) {
        return "table-maintenance:" + original.run().tableId();
    }

    private void release(Admission prior) {
        assertThat(leases.release(key(prior), prior.source().holder(), prior.source().epoch())).isTrue();
    }
}

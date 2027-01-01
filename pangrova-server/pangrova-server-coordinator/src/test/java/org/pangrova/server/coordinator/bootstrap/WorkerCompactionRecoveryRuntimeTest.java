package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunAdmission;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.table.api.enums.ExecutionState;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.maintenance.WorkerCompactionStatus;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class WorkerCompactionRecoveryRuntimeTest {
    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
    private final UUID id = UUID.randomUUID();

    @Test
    void expiredScanCannotYieldOriginalOwnerAfterConcurrentRenewal() {
        var table = UUID.randomUUID();
        var digest = "ab".repeat(32);
        var admission = new WorkerCompactionRunAdmission(new CompactionPlan.Budget(2, 1024, 4, 1024, 128, 4, 2048),
                START.plusSeconds(10), digest, digest, digest, "coordinator", "first", 7);
        var lease = new LeaseEntry("table-maintenance:" + table, "holder", 4, START, START.plusSeconds(5));
        var run = new TableMaintenanceRun(id, table, MaintenanceOperation.COMPACT, "MANUAL",
                MaintenanceRunState.RUNNING, "v1", "", admission.details("tenant", lease), "actor", START, null);

        assertThat(WorkerCompactionRecoveryRuntime.successor(anchor(id, "first", 7, 30), run)).isFalse();
        assertThat(WorkerCompactionRecoveryRuntime.successor(anchor(id, "second", 6, 30), run)).isFalse();
        assertThat(WorkerCompactionRecoveryRuntime.successor(anchor(UUID.randomUUID(), "second", 8, 30), run))
                .isFalse();
        assertThat(WorkerCompactionRecoveryRuntime.successor(anchor(id, "second", 8, 30), run)).isTrue();

        var page = new WorkerCompactionStatus.Page(7, 3, 2, 1, 1, false);
        var active = ExecutionState.RECOVERY_ACTIVE;
        assertThat(WorkerCompactionRecoveryRuntime.outstanding(run, status(run, active, Optional.of(false), page)))
                .contains(page);
        assertThat(WorkerCompactionRecoveryRuntime.outstanding(run, new WorkerCompactionStatus(run, Optional.empty())))
                .isEmpty();
        assertThat(WorkerCompactionRecoveryRuntime.outstanding(run, status(run, active, Optional.empty(), page)))
                .isEmpty();
        assertThat(WorkerCompactionRecoveryRuntime.outstanding(run, status(run, active, Optional.of(true), page)))
                .isEmpty();
        assertThat(WorkerCompactionRecoveryRuntime.outstanding(run,
                status(run, ExecutionState.ORIGINAL_ACTIVE, Optional.of(false), page))).isEmpty();
        assertThat(WorkerCompactionRecoveryRuntime.outstanding(run, status(run, active, Optional.of(false),
                new WorkerCompactionStatus.Page(7, 3, 2, 2, 1, false)))).isEmpty();
        assertThat(WorkerCompactionRecoveryRuntime.outstanding(run, status(run, active, Optional.of(false),
                new WorkerCompactionStatus.Page(7, 3, 0, 0, 0, false)))).isEmpty();
    }

    private static WorkerCompactionStatus status(TableMaintenanceRun run, ExecutionState state,
            Optional<Boolean> live, WorkerCompactionStatus.Page page) {
        return new WorkerCompactionStatus(run, Optional.of(
                new WorkerCompactionStatus.Observation(state, live, Optional.of(page))));
    }

    @Test
    void pendingYieldOnlyFollowsRenewalOfTheSameGrant() {
        var pending = anchor(id, "first", 8, 5);
        var renewed = anchor(id, "first", 8, 20);
        var now = START.plusSeconds(6);
        assertThat(WorkerCompactionRecoveryRuntime.liveGrant(renewed, pending, "coordinator", true, now)).isTrue();
        assertThat(WorkerCompactionRecoveryRuntime.liveGrant(renewed, pending, "coordinator", false, now)).isFalse();
        assertThat(WorkerCompactionRecoveryRuntime.liveGrant(renewed, pending, "other", true, now)).isFalse();
        assertThat(WorkerCompactionRecoveryRuntime.liveGrant(renewed, pending, "coordinator", true,
                renewed.expiresAt())).isFalse();
        assertThat(WorkerCompactionRecoveryRuntime.liveGrant(anchor(id, "first", 9, 20), pending,
                "coordinator", true, now)).isFalse();
        assertThat(WorkerCompactionRecoveryRuntime.sameGrant(anchor(id, "first", 8, 20), pending)).isTrue();
        assertThat(WorkerCompactionRecoveryRuntime.sameGrant(anchor(id, "second", 8, 20), pending)).isFalse();
        assertThat(WorkerCompactionRecoveryRuntime.sameGrant(anchor(id, "first", 9, 20), pending)).isFalse();
        assertThat(WorkerCompactionRecoveryRuntime.sameGrant(anchor(UUID.randomUUID(), "first", 8, 20), pending))
                .isFalse();
    }

    private static ExecutionAnchor anchor(UUID id, String incarnation, long fence, int seconds) {
        return new ExecutionAnchor(id.toString(), "coordinator", incarnation, fence, START, START.plusSeconds(seconds));
    }
}

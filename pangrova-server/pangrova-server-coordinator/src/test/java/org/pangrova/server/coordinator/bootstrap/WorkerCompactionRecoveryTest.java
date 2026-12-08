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
import org.pangrova.table.maintenance.TableControlMaintenanceService;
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

/** Real backend lifecycle for the pre-physical-page phase, not format or Worker qualification. */
@Tag("integration")
class WorkerCompactionRecoveryTest extends ContainerTestBase {
    private static final Duration LEASE = Duration.ofMinutes(5);
    private static final String TENANT = "test-tenant";

    @Test
    void reopensRetiredRunAndAdmitsFreshWorkAfterOriginalLeaseEnds() throws Exception {
        verifyUnissuedRecovery(MigratedPostgres.create());
    }

    @Test
    void preservesIssuedPageUntilItsOwnRecoveryAuthoritySettlesIt() throws Exception {
        verifyIssuedRunRemainsPending(MigratedPostgres.create());
    }

    static void verifyUnissuedRecovery(DataSource db) {
        var tableId = UUID.randomUUID();
        var previous = begin(db, tableId);
        var restarted = new TableControlMaintenanceService(new JdbcTableControlMaintenanceStore(db));
        assertThat(restarted.recoverUnissuedWorkerCompaction(previous.run())).isEmpty();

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

        var replacement = begin(db, tableId);
        assertThat(replacement.run().runId()).isNotEqualTo(previous.run().runId());
        assertThat(replacement.source().epoch()).isGreaterThan(previous.source().epoch());
        assertThat(restarted.requireRun(previous.run().runId())).isEqualTo(recovered);
        retireExecution(db, replacement);
        releaseLease(db, replacement);
        assertThat(restarted.recoverUnissuedWorkerCompaction(replacement.run())).isPresent();
    }

    static void verifyIssuedRunRemainsPending(DataSource db) {
        var previous = begin(db, UUID.randomUUID());
        var plan = new CompactionPlan(previous.source(),
                new TableIdentity("fixture", "physical-id", "/tmp/fixture", "schema"),
                new TableVersionToken("fixture", "1"), "a".repeat(64),
                new CompactionPlan.Budget(4, 65536, 8, 4096, 4096, 4, 4096));
        var page = new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan), List.of(), Optional.empty());
        new JdbcCompactionPageAuthority(db).issue(page);
        retireExecution(db, previous);
        releaseLease(db, previous);
        var restarted = new TableControlMaintenanceService(new JdbcTableControlMaintenanceStore(db));
        assertThat(restarted.recoverUnissuedWorkerCompaction(previous.run())).isEmpty();
        assertThat(restarted.requireRun(previous.run().runId())).isEqualTo(previous.run());
        assertThat(new JdbcCompactionPageAuthority(db).load(page.cursor())).isPresent();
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
        var run = new TableMaintenanceRun(runId, tableId, MaintenanceOperation.COMPACT, "MANUAL",
                MaintenanceRunState.RUNNING, version, "", Map.copyOf(details), "operator", Instant.now(), null);
        new JdbcTableControlMaintenanceStore(db).createRun(run);
        return new Admission(run, source, anchor);
    }

    private static void retireExecution(DataSource db, Admission previous) {
        var original = new JdbcExecutionAnchorStore(db);
        assertThat(original.yield(previous.anchor())).isTrue();
        var restarted = new JdbcExecutionAnchorStore(db);
        var claim = restarted.claimExpired("successor", UUID.randomUUID().toString(), LEASE, 256).stream()
                .filter(anchor -> anchor.executionId().equals(previous.run().runId().toString()))
                .findFirst().orElseThrow();
        assertThat(restarted.release(claim)).isTrue();
        assertThat(restarted.isQueryRetired(claim.executionId())).isTrue();
    }

    private static void releaseLease(DataSource db, Admission previous) {
        var lease = new JdbcDistributedLease(db);
        assertThat(lease.release("table-maintenance:" + previous.run().tableId(),
                previous.source().holder(), previous.source().epoch())).isTrue();
    }
}

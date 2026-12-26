package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergCompactionRecoveryRetirement;
import org.pangrova.persistence.workflow.api.maintenance.IcebergCompactionRecoveryRetirement;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcCompactionPageAuthority;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcTableControlMaintenanceStore;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.exception.TableControlException;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual SDK plan and durable PostgreSQL grants across coordinator process incarnations. */
class IcebergCompactionRecoveryIntegrationTest {
    private static final Duration TTL = Duration.ofMinutes(5);
    @TempDir Path directory;

    @Test
    void successorRetiresOnlyTheUndispatchedPlanAndFencesEveryEarlierGrant() throws Exception {
        var db = MigratedPostgres.create();
        S3SdkWireFixture.exercise(directory, "fixture-bucket", wire ->
                IcebergJdbcPublicationIntegrationTest.verifyRetainedBatches(db,
                        Files.createDirectory(directory.resolve("spool")), wire, 4));
        var page = originalPage(db);
        var run = page.cursor().plan().run();
        var pages = new JdbcCompactionPageAuthority(db);
        var issued = pages.issue(page);
        assertThat(issued.issued().attempts()).hasSize(2);
        var history = new JdbcTableControlMaintenanceStore(db);
        var before = history.findRun(run.runId()).orElseThrow();
        var anchors = new JdbcExecutionAnchorStore(db);
        var original = anchors.current(run.runId().toString()).orElseThrow();
        IcebergCompactionRecoveryRetirement retirement = new JdbcIcebergCompactionRecoveryRetirement(db);
        assertThat(retirement.ownsOriginal(original)).isTrue();
        assertThat(retirement.confirmUnstarted(original)).isFalse();
        var successor = replace(anchors, original);
        assertThat(retirement.confirmUnstarted(successor)).isFalse();
        var leases = new JdbcDistributedLease(db);
        String key = "table-maintenance:" + run.tableId();
        assertThat(leases.release(key, run.holder(), run.epoch())).isTrue();
        assertThat(retirement.confirmUnstarted(original)).isFalse();
        var staleProcess = new ExecutionAnchor(successor.executionId(), successor.ownerId(),
                original.ownerIncarnation(), successor.fencingToken(), successor.acquiredAt(), successor.expiresAt());
        assertThat(retirement.confirmUnstarted(staleProcess)).isFalse();
        assertThat(history.findRun(run.runId())).contains(before);
        assertThat(retirement.confirmUnstarted(successor)).isTrue();
        var terminal = history.findRun(run.runId()).orElseThrow();
        assertThat(terminal.state()).isEqualTo(MaintenanceRunState.FAILED);
        assertThat(terminal.details()).containsAllEntriesOf(before.details())
                .containsEntry("compaction_recovery", "RETIRED_BEFORE_FIRST_WORKER");
        assertThatThrownBy(() -> pages.issue(page)).isInstanceOf(TableControlException.class);
        var replacement = replace(anchors, successor);
        assertThat(retirement.confirmUnstarted(successor)).isFalse();
        assertThat(anchors.releaseDrainedQuery(successor, false)).isFalse();
        assertThat(retirement.confirmUnstarted(replacement)).isTrue();
        assertThat(anchors.releaseDrainedQuery(replacement, false)).isTrue();
        assertThat(anchors.isQueryRetired(original.executionId())).isTrue();
        assertThat(history.findRun(run.runId())).contains(terminal);
        assertThat(pages.load(page.cursor())).contains(issued);
        var next = leases.tryAcquire(key, "new-maintenance", TTL).orElseThrow();
        assertThat(next.epoch()).isGreaterThan(run.epoch());
        assertThat(leases.release(key, run.holder(), run.epoch())).isFalse();
        assertThat(leases.release(key, next.holderId(), next.epoch())).isTrue();
    }

    @Test
    void actualSettledWorkerResultsPreventNoDispatchRetirement() throws Exception {
        var db = MigratedPostgres.create();
        S3SdkWireFixture.exercise(directory, "fixture-bucket", wire ->
                IcebergJdbcPublicationIntegrationTest.verifyRetainedBatches(db,
                        Files.createDirectory(directory.resolve("spool")), wire, 2));
        var page = originalPage(db);
        var run = page.cursor().plan().run();
        var pages = new JdbcCompactionPageAuthority(db);
        var sealed = pages.load(page.cursor()).orElseThrow();
        assertThat(sealed.settled().orElseThrow()).hasSize(1);
        var staged = verifiedObjects(db, run.runId());
        assertThat(staged).hasSize(2);
        var anchors = new JdbcExecutionAnchorStore(db);
        var original = anchors.current(run.runId().toString()).orElseThrow();
        var successor = replace(anchors, original);
        assertThat(new JdbcDistributedLease(db).release("table-maintenance:" + run.tableId(),
                run.holder(), run.epoch())).isTrue();
        IcebergCompactionRecoveryRetirement retirement = new JdbcIcebergCompactionRecoveryRetirement(db);
        assertThat(retirement.ownsOriginal(successor)).isTrue();
        assertThat(retirement.confirmUnstarted(successor)).isFalse();
        assertThat(anchors.releaseDrainedQuery(successor, false)).isFalse();
        assertThat(new JdbcTableControlMaintenanceStore(db).findRun(run.runId()).orElseThrow().state())
                .isEqualTo(MaintenanceRunState.RUNNING);
        assertThat(pages.load(page.cursor())).contains(sealed);
        assertThat(verifiedObjects(db, run.runId())).isEqualTo(staged);
    }

    private static List<String> verifiedObjects(DataSource db, UUID run) throws SQLException {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT to_jsonb(o)::text FROM write_commit_reserved_objects o
                JOIN compaction_group_worker_issuances i ON i.attempt_sha256=o.fingerprint
                WHERE i.run_id=? AND o.execution_id=i.run_id::text AND o.state='VERIFIED'
                ORDER BY o.reservation
                """)) {
            query.setObject(1, run);
            var objects = new ArrayList<String>();
            try (var rows = query.executeQuery()) {
                while (rows.next()) objects.add(rows.getString(1));
            }
            return objects;
        }
    }

    private static CompactionPlanPage originalPage(DataSource db) throws SQLException {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT page_content::text FROM compaction_prepared_plan_pages WHERE page_ordinal=0
                UNION ALL SELECT page_content::text FROM compaction_pages WHERE page_ordinal=0
                """); var rows = query.executeQuery()) {
            assertThat(rows.next()).isTrue();
            var page = CompactionPlanPageCodec.fromJson(rows.getString(1));
            assertThat(rows.next()).isFalse();
            return page;
        }
    }

    private static ExecutionAnchor replace(JdbcExecutionAnchorStore anchors, ExecutionAnchor original) {
        assertThat(anchors.yield(original)).isTrue();
        var next = anchors.claimExpired(original.ownerId(), UUID.randomUUID().toString(), TTL, 256).stream()
                .filter(claim -> original.executionId().equals(claim.executionId())).findFirst().orElseThrow();
        assertThat(next.fencingToken()).isGreaterThan(original.fencingToken());
        assertThat(next.ownerIncarnation()).isNotEqualTo(original.ownerIncarnation());
        return next;
    }
}

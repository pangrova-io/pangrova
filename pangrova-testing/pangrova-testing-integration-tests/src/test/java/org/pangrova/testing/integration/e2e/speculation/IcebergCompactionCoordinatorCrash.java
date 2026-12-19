package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.client.enums.ResultProtocol;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Hold only the final publication insert and terminate its process. No authority or receipt is synthesized. */
final class IcebergCompactionCoordinatorCrash {
    private IcebergCompactionCoordinatorCrash() {}

    static UUID beforePublication(IndependentLocalProcesses processes, UUID table) throws Exception {
        long coordinator = processes.coordinatorPid();
        long left = processes.pid("local-worker-1");
        long right = processes.pid("local-worker-2");
        assertThat(Set.of(coordinator, left, right, ProcessHandle.current().pid())).hasSize(4);
        var executor = Executors.newSingleThreadExecutor();
        try (var locker = processes.metadataDataSource().getConnection(); var sql = locker.createStatement()) {
            locker.setAutoCommit(false);
            sql.execute("LOCK TABLE iceberg_catalog_publications IN SHARE MODE");
            var original = executor.submit(() -> {
                try (var client = processes.openJdbc(); var command = client.createStatement()) {
                    command.execute("COMPACT lake.db.docs");
                    throw new AssertionError("COMPACT acknowledged publication before the catalog CAS");
                } catch (SQLException transport) {
                    return transport;
                }
            });
            UUID run = await("original SDK publication blocked at the final insert")
                    .pollInSameThread().atMost(90, TimeUnit.SECONDS).until(() -> {
                        if (original.isDone()) throw original.get();
                        return blockedRun(locker, table);
                    }, java.util.Objects::nonNull);
            processes.restartStageCoordinatorKeepingWorkers(locker::rollback);
            assertThat((Throwable) original.get(30, TimeUnit.SECONDS)).isNotNull();
            assertThat(processes.coordinatorPid()).isNotEqualTo(coordinator);
            assertThat(processes.pid("local-worker-1")).isEqualTo(left);
            assertThat(processes.pid("local-worker-2")).isEqualTo(right);
            await("fresh recovery claim and expired original maintenance lease").pollInSameThread()
                    .atMost(180, TimeUnit.SECONDS).until(() -> claimed(locker, run));
            status(processes, run, "RUNNING");
            return run;
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static UUID blockedRun(Connection connection, UUID table) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT r.run_id FROM table_control_maintenance_run r
                WHERE r.table_id=? AND r.operation='COMPACT' AND r.state='RUNNING'
                  AND EXISTS (SELECT 1 FROM pg_locks b
                      WHERE b.relation='iceberg_catalog_publications'::regclass AND NOT b.granted
                        AND b.mode='RowExclusiveLock' AND pg_backend_pid()=ANY(pg_blocking_pids(b.pid)))
                  AND (SELECT count(*) FROM compaction_pages p
                       WHERE p.run_id=r.run_id AND p.settled_at IS NOT NULL)=2
                  AND (SELECT count(*) FROM compaction_group_worker_issuances i
                       WHERE i.run_id=r.run_id AND i.drained_at IS NOT NULL)=2
                """)) {
            query.setObject(1, table);
            try (var row = query.executeQuery()) {
                if (!row.next()) return null;
                var run = row.getObject(1, UUID.class);
                assertThat(row.next()).isFalse();
                return run;
            }
        }
    }

    private static boolean claimed(Connection connection, UUID run) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM table_control_maintenance_run r
                JOIN execution_anchor x ON x.execution_id=r.run_id::text
                WHERE r.run_id=? AND r.state='RUNNING' AND x.recovery_drain_state=1
                    AND x.expires_at>clock_timestamp()
                    AND x.fencing_token>(r.details->>'compaction_execution_fence')::bigint
                    AND x.owner_incarnation<>r.details->>'compaction_owner_incarnation'
                    AND NOT EXISTS (SELECT 1 FROM distributed_lease l
                        WHERE l.lease_key='table-maintenance:'||r.table_id AND l.expires_at>clock_timestamp())
                """)) {
            query.setObject(1, run);
            try (var row = query.executeQuery()) {
                return row.next();
            }
        }
    }

    static void verifyRetirement(IndependentLocalProcesses processes, UUID run) throws Exception {
        try (var connection = processes.metadataDataSource().getConnection();
             var query = connection.prepareStatement("""
                SELECT 1 FROM table_control_maintenance_run r
                WHERE r.run_id=? AND r.state='SUCCEEDED'
                  AND ((details->>'iceberg_recovery_publication')::jsonb->>'fence')::bigint
                      >(r.details->>'compaction_execution_fence')::bigint
                  AND ((details->>'iceberg_recovery_publication')::jsonb->>'epoch')::bigint
                      >(r.details->>'lease_epoch')::bigint
                  AND NOT EXISTS (SELECT 1 FROM execution_anchor x WHERE x.execution_id=r.run_id::text)
                """)) {
            query.setObject(1, run);
            await("publication receipt with retired recovery claim").pollInSameThread().atMost(90, TimeUnit.SECONDS)
                    .until(() -> {
                        try (var row = query.executeQuery()) {
                            return row.next();
                        }
                    });
        }
        status(processes, run, "SUCCEEDED");
    }

    private static void status(IndependentLocalProcesses processes, UUID run, String state) throws Exception {
        var result = processes.query("CALL lake.system.compaction_status('db.docs','" + run + "')",
                ResultProtocol.GRPC_TLS);
        assertThat(result.output()).contains(run.toString(), state);
    }
}

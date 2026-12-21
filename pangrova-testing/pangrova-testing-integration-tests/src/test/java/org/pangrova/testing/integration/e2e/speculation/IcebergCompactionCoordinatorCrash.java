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

/** Block final settlement or publication and terminate its process. No authority or receipt is synthesized. */
final class IcebergCompactionCoordinatorCrash {
    private IcebergCompactionCoordinatorCrash() {}

    record Interrupted(UUID run, java.time.Instant firstSettlement, String attempts) {}

    static Interrupted beforePublication(IndependentLocalProcesses processes, UUID table, boolean pendingPage)
            throws Exception {
        long coordinator = processes.coordinatorPid();
        long left = processes.pid("local-worker-1");
        long right = processes.pid("local-worker-2");
        assertThat(Set.of(coordinator, left, right, ProcessHandle.current().pid())).hasSize(4);
        var executor = Executors.newSingleThreadExecutor();
        try (var locker = processes.metadataDataSource().getConnection(); var sql = locker.createStatement()) {
            if (pendingPage) installSettlementBarrier(locker);
            locker.setAutoCommit(false);
            if (pendingPage) sql.execute("SELECT pg_advisory_xact_lock(161,2)");
            else sql.execute("LOCK TABLE iceberg_catalog_publications IN SHARE MODE");
            var original = executor.submit(() -> {
                try (var client = processes.openJdbc(); var command = client.createStatement()) {
                    command.execute("COMPACT lake.db.docs");
                    throw new AssertionError("COMPACT acknowledged publication before the catalog CAS");
                } catch (SQLException transport) {
                    return transport;
                }
            });
            UUID run = await("original run at the selected transaction boundary")
                    .pollInSameThread().atMost(90, TimeUnit.SECONDS).until(() -> {
                        if (original.isDone()) throw original.get();
                        return blockedRun(locker, table, pendingPage);
                    }, java.util.Objects::nonNull);
            var interrupted = originalWork(locker, run, pendingPage);
            processes.restartStageCoordinatorKeepingWorkers(() -> {
                locker.rollback();
                if (pendingPage) {
                    sql.execute("DROP TRIGGER pause_test_final_page ON compaction_pages");
                    sql.execute("DROP FUNCTION pause_test_final_page()");
                    locker.commit();
                }
                assertThat(originalWork(locker, run, pendingPage)).isEqualTo(interrupted);
            });
            assertThat((Throwable) original.get(30, TimeUnit.SECONDS)).isNotNull();
            assertThat(processes.coordinatorPid()).isNotEqualTo(coordinator);
            assertThat(processes.pid("local-worker-1")).isEqualTo(left);
            assertThat(processes.pid("local-worker-2")).isEqualTo(right);
            await("fresh recovery claim and expired original maintenance lease").pollInSameThread()
                    .atMost(180, TimeUnit.SECONDS).until(() -> claimed(locker, run));
            status(processes, run, "RUNNING");
            return interrupted;
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static void installSettlementBarrier(Connection connection) throws SQLException {
        try (var create = connection.createStatement()) {
            create.execute("""
                    CREATE FUNCTION pause_test_final_page() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        PERFORM pg_advisory_xact_lock(161,2);
                        RETURN NEW;
                    END $$;
                    CREATE TRIGGER pause_test_final_page BEFORE UPDATE OF settled_at ON compaction_pages
                        FOR EACH ROW WHEN (OLD.page_ordinal=1 AND NEW.settled_at IS NOT NULL)
                        EXECUTE FUNCTION pause_test_final_page()
                    """);
        }
    }

    private static Interrupted originalWork(Connection connection, UUID run, boolean pendingPage) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT p.page_ordinal,p.settled_at,i.issuance_event_id,i.drained_at
                FROM compaction_pages p JOIN compaction_group_worker_issuances i USING(run_id,page_ordinal)
                WHERE p.run_id=? ORDER BY p.page_ordinal
                """)) {
            query.setObject(1, run);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isZero();
                assertThat(rows.getTimestamp(4)).isNotNull();
                var first = rows.getTimestamp(2).toInstant();
                var firstTask = rows.getString(3);
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isOne();
                assertThat(rows.getTimestamp(4)).isNotNull();
                assertThat(rows.getTimestamp(2) == null).isEqualTo(pendingPage);
                var tasks = firstTask + "," + rows.getString(3);
                assertThat(rows.next()).isFalse();
                org.slf4j.LoggerFactory.getLogger(IcebergCompactionCoordinatorCrash.class).info(
                        "Iceberg run={} firstSettlement={} pendingTail={} attempts={}", run, first, pendingPage, tasks);
                return new Interrupted(run, first, tasks);
            }
        }
    }

    private static UUID blockedRun(Connection connection, UUID table, boolean pendingPage) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT r.run_id FROM table_control_maintenance_run r
                WHERE r.table_id=? AND r.operation='COMPACT' AND r.state='RUNNING'
                  AND EXISTS (SELECT 1 FROM pg_locks b
                      WHERE NOT b.granted AND pg_backend_pid()=ANY(pg_blocking_pids(b.pid))
                        AND CASE WHEN ? THEN b.locktype='advisory' AND b.classid=161 AND b.objid=2
                            ELSE b.relation='iceberg_catalog_publications'::regclass AND b.mode='RowExclusiveLock' END)
                  AND (SELECT count(*) FROM compaction_pages p
                       WHERE p.run_id=r.run_id AND p.settled_at IS NOT NULL)=?
                  AND (SELECT count(*) FROM compaction_group_worker_issuances i
                       WHERE i.run_id=r.run_id AND i.drained_at IS NOT NULL)=2
                """)) {
            query.setObject(1, table);
            query.setBoolean(2, pendingPage);
            query.setInt(3, pendingPage ? 1 : 2);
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

    static void verifyRetirement(IndependentLocalProcesses processes, Interrupted interrupted) throws Exception {
        var run = interrupted.run();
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
            assertThat(originalWork(connection, run, false)).isEqualTo(interrupted);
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

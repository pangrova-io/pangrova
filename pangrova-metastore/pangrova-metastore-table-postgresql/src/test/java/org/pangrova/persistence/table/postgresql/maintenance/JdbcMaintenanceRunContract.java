package org.pangrova.persistence.table.postgresql.maintenance;

import org.pangrova.table.api.enums.MaintenanceRunDisposition;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.table.api.enums.TableControlProvenance;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.exception.TableControlException;
import org.pangrova.table.api.maintenance.MaintenanceRunTransition;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.ownership.TableControlRecord;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Ordinary terminal-history contract exercised against a real PostgreSQL DataSource. */
final class JdbcMaintenanceRunContract {
    private static final Instant NOW = Instant.parse("2026-05-01T00:00:00.123456789Z");

    private JdbcMaintenanceRunContract() {}

    static void exactTerminalReceipt(DataSource source) {
        var store = new JdbcTableControlMaintenanceStore(source);
        var run = admission();
        store.createRun(run);
        assertThat(run.startedAt()).isEqualTo(NOW.truncatedTo(ChronoUnit.MICROS));
        assertThatThrownBy(() -> store.createRun(run)).isInstanceOf(TableControlException.class);
        var wrongAdmission = new TableMaintenanceRun(run.runId(), run.tableId(), run.operation(), run.mode(),
                MaintenanceRunState.RUNNING, run.versionBefore(), "", Map.of("admission", "changed"),
                run.actor(), run.startedAt(), null);
        assertThatThrownBy(() -> store.applyTerminalTransition(success(wrongAdmission, NOW.plusSeconds(1))))
                .isInstanceOf(TableControlException.class);
        assertThat(new JdbcTableControlMaintenanceStore(source).listRuns(run.tableId(), 10)).containsExactly(run);
        var intended = success(run, NOW.plusSeconds(2));
        var applied = store.applyTerminalTransition(intended);
        assertThat(applied.disposition()).isEqualTo(MaintenanceRunDisposition.APPLIED);
        assertThat(applied.run()).isEqualTo(intended.terminal());
        var restarted = new JdbcTableControlMaintenanceStore(source);
        var replay = restarted.applyTerminalTransition(success(run, NOW.plusSeconds(3)));
        assertThat(replay.disposition()).isEqualTo(MaintenanceRunDisposition.REPLAYED);
        assertThat(replay.run()).isEqualTo(applied.run());
        assertThat(replay.run().details()).containsEntry("admission", "original");
        assertThatThrownBy(() -> restarted.applyTerminalTransition(failure(run))).isInstanceOf(TableControlException.class);
        assertThat(restarted.listRuns(run.tableId(), 10)).containsExactly(intended.terminal());
    }

    static void concurrentTerminalWriter(DataSource source) throws Exception {
        var firstStore = new JdbcTableControlMaintenanceStore(source);
        var secondStore = new JdbcTableControlMaintenanceStore(source);
        var run = admission();
        firstStore.createRun(run);
        var first = success(run, NOW.plusSeconds(1));
        var second = failure(run);
        CountDownLatch gate = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var left = executor.submit(() -> settleAfter(gate, firstStore, first));
            var right = executor.submit(() -> settleAfter(gate, secondStore, second));
            gate.countDown();
            boolean leftApplied = left.get(10, TimeUnit.SECONDS);
            boolean rightApplied = right.get(10, TimeUnit.SECONDS);
            assertThat(leftApplied ^ rightApplied).isTrue();
            assertThat(new JdbcTableControlMaintenanceStore(source).listRuns(run.tableId(), 10))
                    .containsExactly(leftApplied ? first.terminal() : second.terminal());
        } finally {
            executor.shutdownNow();
        }
    }

    static void commitAcknowledgementLoss(DataSource source) {
        var ordinary = new JdbcTableControlMaintenanceStore(source);
        // Simulate a lost acknowledgement only after a real PostgreSQL COMMIT.
        var run = admission();
        ordinary.createRun(run);
        var intended = success(run, NOW.plusSeconds(1));
        var uncertain = new JdbcTableControlMaintenanceStore(commitFailure(source, true));
        var recovered = uncertain.applyTerminalTransition(intended);
        assertThat(recovered.disposition()).isEqualTo(MaintenanceRunDisposition.REPLAYED);
        assertThat(recovered.run()).isEqualTo(intended.terminal());
        assertThat(ordinary.listRuns(run.tableId(), 10)).containsExactly(intended.terminal());
        // Failure before COMMIT must not result in a second mutation or an invented receipt.
        var another = admission();
        ordinary.createRun(another);
        var beforeCommit = new JdbcTableControlMaintenanceStore(commitFailure(source, false));
        assertThatThrownBy(() -> beforeCommit.applyTerminalTransition(success(another, NOW.plusSeconds(2))))
                .isInstanceOf(TableControlException.class).hasMessageContaining("confirm maintenance terminal receipt");
        assertThat(ordinary.listRuns(another.tableId(), 10)).containsExactly(another);
    }

    private static boolean settleAfter(CountDownLatch gate, JdbcTableControlMaintenanceStore store,
            MaintenanceRunTransition transition) throws Exception {
        if (!gate.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("Test start was not signalled");
        try {
            return store.applyTerminalTransition(transition).disposition() == MaintenanceRunDisposition.APPLIED;
        } catch (TableControlException rejected) {
            return false;
        }
    }

    private static MaintenanceRunTransition success(TableMaintenanceRun run, Instant completedAt) {
        return new MaintenanceRunTransition(run,
                run.finished(MaintenanceRunState.SUCCEEDED, "v2", Map.of("rows", "1"), completedAt));
    }

    private static MaintenanceRunTransition failure(TableMaintenanceRun run) {
        return new MaintenanceRunTransition(run,
                run.finished(MaintenanceRunState.FAILED, "", Map.of("reason", "failure"), NOW.plusSeconds(5)));
    }

    private static TableMaintenanceRun admission() {
        var table = TableControlRecord.builder()
                .tableId(UUID.randomUUID()).name("cat", "db", "table")
                .format("ICEBERG").formatTableUuid("uuid-table")
                .ownershipMode(OwnershipMode.MANAGED).state(TableControlState.ACTIVE)
                .provenance(TableControlProvenance.CREATED).metadataRevision(1)
                .createdAt(NOW).updatedAt(NOW).build();
        return TableMaintenanceRun.running(table, MaintenanceOperation.COMPACT, "MANUAL", "v1", "alice", NOW,
                Map.of("admission", "original"));
    }

    private static DataSource commitFailure(DataSource source, boolean afterCommit) {
        AtomicBoolean firstCommit = new AtomicBoolean(true);
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(), new Class<?>[]{DataSource.class},
                (proxy, method, arguments) -> {
                    Object result = invoke(source, method, arguments);
                    if (result instanceof Connection connection) {
                        return Proxy.newProxyInstance(Connection.class.getClassLoader(),
                                new Class<?>[]{Connection.class}, (ignored, operation, operands) -> {
                                    if (operation.getName().equals("commit") && firstCommit.compareAndSet(true, false)) {
                                        if (afterCommit) invoke(connection, operation, operands);
                                        throw new SQLException("controlled local commit acknowledgement failure");
                                    }
                                    return invoke(connection, operation, operands);
                                });
                    }
                    return result;
                });
    }

    private static Object invoke(Object target, Method method, Object[] arguments) throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }
}

package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.server.coordinator.bootstrap.CoordinatorProcessQualificationSupport;
import org.pangrova.server.coordinator.bootstrap.MetaMaintenanceObservation;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Pause and terminate the original Coordinator at a real Meta settlement or publication boundary. */
public final class IcebergCompactionCoordinatorCrash {
    private IcebergCompactionCoordinatorCrash() {}

    record Interrupted(UUID table, UUID run, boolean pendingPage, long epoch,
            ProcessCompactionPage first, ProcessCompactionPage second, String pendingAttempts) {}

    /** Must be configured before the Coordinator is first started. */
    static Path configure(IndependentLocalProcesses processes) throws IOException {
        return processes.enableCoordinatorQualification(IcebergCompactionCrashMain.class,
                IcebergCompactionCrashMain.DIRECTORY_PROPERTY, "iceberg-compaction-crash",
                CoordinatorProcessQualificationSupport.class);
    }

    public static void observe(Path directory, String point, UUID table, UUID run, long epoch, long ordinal,
            String evidence) throws IOException {
        var armed = directory.resolve("armed");
        if (!Files.isRegularFile(armed)) return;
        var fields = Files.readString(armed).split(" ", -1);
        if (fields.length != 3 || !fields[0].equals(point) || !fields[1].equals(table.toString())
                || Long.parseLong(fields[2]) != ordinal) return;
        var marker = directory.resolve("paused");
        var contents = List.of(point, table.toString(), run.toString(), Long.toString(epoch),
                Long.toString(ordinal), evidence);
        if (!Files.exists(marker)) {
            var temporary = Files.createTempFile(directory, "compaction-", ".pending");
            Files.write(temporary, contents);
            Files.move(temporary, marker, StandardCopyOption.ATOMIC_MOVE);
        }
        if (!Files.readAllLines(marker).equals(contents)) {
            throw new IOException("Original compaction boundary changed");
        }
        long expires = System.nanoTime() + TimeUnit.SECONDS.toNanos(150);
        while (Files.isRegularFile(armed)) {
            if (System.nanoTime() >= expires) throw new IOException("Original compaction owner survived boundary");
            try {
                Thread.sleep(20);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("Original compaction observation interrupted", interrupted);
            }
        }
    }

    static Interrupted beforePublication(IndependentLocalProcesses processes, UUID table, boolean pendingPage,
            Path directory) throws Exception {
        long coordinator = processes.coordinatorPid();
        long left = processes.pid("local-worker-1");
        long right = processes.pid("local-worker-2");
        assertThat(Set.of(coordinator, left, right, ProcessHandle.current().pid())).hasSize(4);
        var point = pendingPage ? "settlement" : "publication";
        long expectedOrdinal = pendingPage ? 1 : 0;
        var armed = directory.resolve("armed");
        var command = point + " " + table + " " + expectedOrdinal;
        var pending = Files.createTempFile(directory, "command-", ".pending");
        Files.writeString(pending, command);
        Files.move(pending, armed, StandardCopyOption.ATOMIC_MOVE);
        Files.deleteIfExists(directory.resolve("paused"));
        var executor = Executors.newSingleThreadExecutor();
        try {
            var original = executor.submit(() -> {
                try (var client = processes.openJdbc(); var sql = client.createStatement()) {
                    sql.execute("COMPACT lake.db.docs");
                    throw new AssertionError("COMPACT acknowledged publication before the observed boundary");
                } catch (SQLException transport) {
                    return transport;
                }
            });
            await("original run at the observed Meta " + point + " boundary")
                    .pollInSameThread().atMost(90, TimeUnit.SECONDS).until(() -> {
                        if (original.isDone()) throw original.get();
                        return Files.isRegularFile(directory.resolve("paused"));
                    }, java.util.Objects::nonNull);
            var marker = Files.readAllLines(directory.resolve("paused"));
            assertThat(marker).hasSize(6);
            assertThat(marker.get(0)).isEqualTo(point);
            assertThat(marker.get(1)).isEqualTo(table.toString());
            var run = UUID.fromString(marker.get(2));
            long epoch = Long.parseLong(marker.get(3));
            assertThat(Long.parseLong(marker.get(4))).isEqualTo(expectedOrdinal);
            String evidence = marker.get(5);
            if (pendingPage) assertThat(evidence).startsWith("[").contains("]").isNotEqualTo("[]");

            var authority = processes.stageAuthority();
            var encoded = authority.meta().maintenance(authority.coordinator(), run, false);
            var running = MetaMaintenanceObservation.runningCompact(encoded, table, run);
            assertThat(Long.parseLong(running.details().get("lease_epoch"))).isEqualTo(epoch);
            var first = authority.meta().settled(authority.coordinator(), table, run, epoch, 0);
            ProcessCompactionPage second = null;
            if (!pendingPage) second = authority.meta().settled(authority.coordinator(), table, run, epoch, 1);
            var interrupted = new Interrupted(table, run, pendingPage, epoch, first, second,
                    pendingPage ? evidence : "");
            processes.restartStageCoordinatorKeepingWorkers(() -> {
                assertThat(Files.readAllLines(directory.resolve("paused"))).isEqualTo(marker);
                disarm(directory);
            });
            assertThat((Throwable) original.get(30, TimeUnit.SECONDS)).isNotNull();
            assertThat(processes.coordinatorPid()).isNotEqualTo(coordinator);
            assertThat(processes.pid("local-worker-1")).isEqualTo(left);
            assertThat(processes.pid("local-worker-2")).isEqualTo(right);
            await("fresh Meta recovery owner for the original compaction").pollInSameThread()
                    .atMost(180, TimeUnit.SECONDS).until(() -> recovered(processes, run));
            status(processes, run, "RUNNING");
            return interrupted;
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
            disarm(directory);
        }
    }

    private static void disarm(Path directory) throws IOException {
        Files.deleteIfExists(directory.resolve("armed"));
        Files.deleteIfExists(directory.resolve("paused"));
    }

    private record Status(String state, String executionState, Object originalLeaseLive) {}

    private static Status status(IndependentLocalProcesses processes, UUID run) throws SQLException {
        try (var connection = processes.openJdbc(); var statement = connection.createStatement();
                var rows = statement.executeQuery(
                        "CALL lake.system.compaction_status('db.docs','" + run + "')")) {
            assertThat(rows.next()).isTrue();
            var value = new Status(rows.getString("state"), rows.getString("execution_state"),
                    rows.getObject("original_lease_live"));
            assertThat(rows.next()).isFalse();
            return value;
        }
    }

    private static boolean recovered(IndependentLocalProcesses processes, UUID run) {
        try {
            var observed = status(processes, run);
            return "RUNNING".equals(observed.state()) && "RECOVERY_ACTIVE".equals(observed.executionState())
                    && Boolean.FALSE.equals(observed.originalLeaseLive());
        } catch (SQLException | RuntimeException unavailable) {
            return false;
        }
    }

    static void verifyRetirement(IndependentLocalProcesses processes, Interrupted interrupted) throws Exception {
        var authority = processes.stageAuthority();
        var run = interrupted.run();
        await("original compaction terminal after recovery").pollInSameThread().atMost(180, TimeUnit.SECONDS)
                .until(() -> {
                    try {
                        var observed = status(processes, run);
                        return "SUCCEEDED".equals(observed.state());
                    } catch (SQLException | RuntimeException terminal) {
                        return false;
                    }
                });
        var encoded = authority.meta().maintenance(authority.coordinator(), run, false);
        var result = MetaMaintenanceObservation.compact(encoded, interrupted.table(), run);
        assertThat(result.state().name()).isEqualTo("SUCCEEDED");
        assertThat(result.isWorkerCompaction()).isTrue();
        assertThat(result.versionAfter()).isNotBlank();
        var first = authority.meta().settled(authority.coordinator(), interrupted.table(), run,
                interrupted.epoch(), 0);
        assertThat(first).isEqualTo(interrupted.first());
        if (interrupted.pendingPage()) {
            var tail = authority.meta().settled(authority.coordinator(), interrupted.table(), run,
                    interrupted.epoch(), 1);
            assertThat(tail.groups()).hasSize(1);
            assertThat(tail.plan().next()).isEmpty();
        } else {
            var tail = authority.meta().settled(authority.coordinator(), interrupted.table(), run,
                    interrupted.epoch(), 1);
            assertThat(tail).isEqualTo(interrupted.second());
        }
        status(processes, run, "SUCCEEDED");
    }

    private static void status(IndependentLocalProcesses processes, UUID run, String state) throws Exception {
        var result = processes.query("CALL lake.system.compaction_status('db.docs','" + run + "')",
                ResultProtocol.GRPC_TLS);
        assertThat(result.output()).contains(run.toString(), state);
    }
}

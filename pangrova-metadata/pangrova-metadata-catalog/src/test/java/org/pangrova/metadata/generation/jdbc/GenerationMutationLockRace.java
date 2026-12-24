package org.pangrova.metadata.generation.jdbc;

import javax.sql.DataSource;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual PostgreSQL lock waiter and clock witness, never a mocked or artificially delayed clock. */
final class GenerationMutationLockRace {
    private GenerationMutationLockRace() {}

    static Instant databaseNow(DataSource source) throws Exception {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var row = statement.executeQuery("SELECT clock_timestamp()")) {
            assertThat(row.next()).isTrue();
            return row.getTimestamp(1).toInstant();
        }
    }

    static <T> T blockedPast(DataSource source, String lockSql, Instant expires, Callable<T> action)
            throws Exception {
        var executor = Executors.newSingleThreadExecutor();
        try (var blocker = source.getConnection()) {
            blocker.setAutoCommit(false);
            try (var statement = blocker.createStatement(); var rows = statement.executeQuery(lockSql)) {
                assertThat(rows.next()).isTrue();
            }
            int pid;
            try (var statement = blocker.createStatement();
                    var row = statement.executeQuery("SELECT pg_backend_pid()")) {
                assertThat(row.next()).isTrue();
                pid = row.getInt(1);
            }
            var pending = executor.submit(action);
            awaitBlocked(source, pid, expires);
            waitPast(blocker, expires);
            blocker.commit();
            return pending.get(10, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static void awaitBlocked(DataSource source, int blockerPid, Instant expires) {
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(4)).untilAsserted(() -> {
            try (var observer = source.getConnection(); var statement = observer.prepareStatement(
                    "SELECT xact_start,clock_timestamp() FROM pg_stat_activity WHERE ?=ANY(pg_blocking_pids(pid))")) {
                statement.setInt(1, blockerPid);
                try (var row = statement.executeQuery()) {
                    assertThat(row.next()).isTrue();
                    assertThat(row.getTimestamp(1).toInstant()).isBefore(expires);
                    assertThat(row.getTimestamp(2).toInstant()).isBefore(expires);
                    assertThat(row.next()).isFalse();
                }
            }
        });
    }

    static void waitUntilAfter(DataSource source, Instant expires) throws Exception {
        try (var connection = source.getConnection()) {
            waitPast(connection, expires);
        }
    }

    private static void waitPast(Connection blocker, Instant expires) throws Exception {
        try (var statement = blocker.prepareStatement(
                "SELECT pg_sleep(GREATEST(0,EXTRACT(EPOCH FROM (?::timestamptz-clock_timestamp())))+0.05)")) {
            statement.setObject(1, expires.atOffset(ZoneOffset.UTC));
            statement.execute();
        }
        try (var statement = blocker.createStatement(); var row = statement.executeQuery("SELECT clock_timestamp()")) {
            assertThat(row.next()).isTrue();
            assertThat(row.getTimestamp(1).toInstant()).isAfter(expires);
        }
    }
}

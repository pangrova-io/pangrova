package org.pangrova.metadata.governance;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;
import org.pangrova.testing.testkit.ContainerTestBase;

import javax.sql.DataSource;
import java.util.ArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Real result history across new executions, concurrent writers and old metadata migration. */
class QualityResultIdentityMigrationIntegrationTest extends ContainerTestBase {
    @Test
    void generatedIdsSurviveConnectionReopen() throws Exception {
        DataSource dataSource = SharedPostgresContainer.isolatedDataSource("quality_result_identity");
        Flyway.configure().dataSource(dataSource).locations("classpath:db/migration").target("434").load().migrate();
        insert(dataSource, "before");
        insert(dataSource, "after");
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT result_id,rule_name FROM quality_check_results ORDER BY result_id")) {
            var names = new ArrayList<String>();
            while (rows.next()) {
                assertThat(rows.getLong(1)).isPositive();
                names.add(rows.getString(2));
            }
            assertThat(names).containsExactly("before", "after");
        }
    }

    @Test
    void concurrentNewExecutionsNeverOverwriteEachOther() throws Exception {
        DataSource dataSource = SharedPostgresContainer.isolatedDataSource("quality_result_concurrent");
        Flyway.configure().dataSource(dataSource).locations("classpath:db/migration").target("434").load().migrate();
        var executor = Executors.newFixedThreadPool(4);
        var start = new CountDownLatch(1);
        try {
            var pending = new ArrayList<java.util.concurrent.Future<?>>();
            for (int writer = 0; writer < 4; writer++) {
                int id = writer;
                pending.add(executor.submit(() -> {
                    if (!start.await(10, TimeUnit.SECONDS)) throw new IllegalStateException("start missing");
                    for (int run = 0; run < 10; run++) insert(dataSource, "writer-" + id + "-run-" + run);
                    return null;
                }));
            }
            start.countDown();
            for (var future : pending) future.get(20, TimeUnit.SECONDS);
            try (var connection = dataSource.getConnection(); var statement = connection.createStatement();
                    var rows = statement.executeQuery("SELECT count(*),count(DISTINCT result_id),count(DISTINCT rule_name),"
                            + "min(result_id) FROM quality_check_results")) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getInt(1)).isEqualTo(40);
                assertThat(rows.getInt(2)).isEqualTo(40);
                assertThat(rows.getInt(3)).isEqualTo(40);
                assertThat(rows.getLong(4)).isPositive();
            }
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void migrationPreservesLegacyRowsAndAllocatesBeyondExistingIdentities() throws Exception {
        DataSource dataSource = SharedPostgresContainer.isolatedDataSource("quality_result_upgrade");
        Flyway.configure().dataSource(dataSource).locations("classpath:db/migration").target("66").load().migrate();
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.executeUpdate("INSERT INTO quality_check_results (result_id,rule_id,rule_name,table_name,"
                    + "severity,check_time,passed,total_rows,failed_rows,execution_time_ms) VALUES "
                    + "(0,1,'legacy-zero','orders','ERROR',timestamp '2026-01-01',false,10,2,1),"
                    + "(501,1,'legacy-high','orders','ERROR',timestamp '2026-01-01',false,10,2,1)");
        }
        Flyway.configure().dataSource(dataSource).locations("classpath:db/migration").target("434").load().migrate();
        insert(dataSource, "new-first");
        insert(dataSource, "new-second");
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT result_id,rule_name FROM quality_check_results ORDER BY result_id")) {
            var ids = new ArrayList<Long>();
            var names = new ArrayList<String>();
            while (rows.next()) {
                ids.add(rows.getLong(1));
                names.add(rows.getString(2));
            }
            assertThat(ids).containsExactly(0L, 501L, 502L, 503L);
            assertThat(names).containsExactly("legacy-zero", "legacy-high", "new-first", "new-second");
        }
    }

    private static void insert(DataSource source, String name) throws java.sql.SQLException {
        try (var connection = source.getConnection(); var statement = connection.prepareStatement(
                "INSERT INTO quality_check_results (rule_id,rule_name,table_name,severity,check_time,"
                        + "passed,total_rows,failed_rows,execution_time_ms,error_message) "
                        + "VALUES (1,?,'orders','ERROR',timestamp '2026-01-01',false,10,2,1,'actual failure')")) {
            statement.setString(1, name);
            assertThat(statement.executeUpdate()).isEqualTo(1);
        }
    }
}

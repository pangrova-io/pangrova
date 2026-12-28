package org.pangrova.testing.testkit.postgres;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.ContainerTestBase;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SemanticViewRetirementIntegrationTest extends ContainerTestBase {
    @Test
    void emptyUpgradeRetiresOnlyTheSemanticViewRelations() throws Exception {
        var source = beforeRetirement();
        var next = retirement(source);
        assertThat(next.migrate().migrationsExecuted).isOne();
        next.validate();
        assertThat(next.migrate().migrationsExecuted).isZero();
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT to_regclass('semantic_view_active_versions'),
                               to_regclass('semantic_view_versions'),
                               to_regclass('evaluation_dataset_versions'),
                               to_regclass('evaluation_runs')
                        """)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(1)).isNull();
            assertThat(rows.getString(2)).isNull();
            assertThat(rows.getString(3)).isEqualTo("evaluation_dataset_versions");
            assertThat(rows.getString(4)).isEqualTo("evaluation_runs");
        }
    }

    @Test
    void anUnpublishedDefinitionAlsoPreventsRetirement() throws Exception {
        var source = beforeRetirement();
        try (var writer = source.getConnection()) {
            insertDefinition(writer);
        }
        assertThatThrownBy(() -> retirement(source).migrate())
                .isInstanceOf(FlywayException.class)
                .hasStackTraceContaining("Cannot retire nonempty PostgreSQL Semantic View tables");
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT definition_json->>'key', (SELECT count(*) FROM semantic_view_active_versions)
                        FROM semantic_view_versions WHERE view_name = 'sales'
                        """)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(1)).isEqualTo("amount");
            assertThat(rows.getLong(2)).isZero();
            assertThat(rows.next()).isFalse();
        }
    }

    @Test
    void fixedTransactionSnapshotsCannotHideAnEarlierWriter() throws Exception {
        var source = beforeRetirement();
        var fixed = Flyway.configure().dataSource(source).locations("classpath:db/migration").target("434")
                .initSql("SET default_transaction_isolation = 'repeatable read'").load();
        assertThatThrownBy(fixed::migrate)
                .isInstanceOf(FlywayException.class)
                .hasStackTraceContaining("Semantic View retirement requires READ COMMITTED isolation");
        assertThat(retirement(source).migrate().migrationsExecuted).isOne();
    }

    @Test
    void retirementSeesTheWriterThatCommitsWhileExclusiveLockIsPending() throws Exception {
        var source = beforeRetirement();
        var next = retirement(source);
        var executor = Executors.newSingleThreadExecutor(r -> new Thread(r, "semantic-retirement"));
        try (var writer = source.getConnection()) {
            writer.setAutoCommit(false);
            insertDefinition(writer);
            publish(writer);
            var migration = executor.submit(next::migrate);
            awaitExclusiveLock(writer);
            writer.commit();
            assertThatThrownBy(() -> migration.get(15, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(FlywayException.class)
                    .hasStackTraceContaining("Cannot retire nonempty PostgreSQL Semantic View tables");
        } finally {
            executor.shutdown();
            assertThat(executor.awaitTermination(15, TimeUnit.SECONDS)).isTrue();
        }
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT v.owner_principal, v.definition_json->>'key', a.publication_epoch
                        FROM semantic_view_versions v JOIN semantic_view_active_versions a
                          USING (tenant_id, catalog_name, schema_name, view_name)
                        WHERE a.active_version = v.version AND v.view_name = 'sales'
                        """)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(1)).isEqualTo("alice");
            assertThat(rows.getString(2)).isEqualTo("amount");
            assertThat(rows.getLong(3)).isEqualTo(4);
            assertThat(rows.next()).isFalse();
        }
    }

    private static DataSource beforeRetirement() throws SQLException {
        var source = SharedPostgres.productionTopologyDataSource("semantic_retirement");
        Flyway.configure().dataSource(source).locations("classpath:db/migration").target("433").load().migrate();
        return source;
    }

    private static Flyway retirement(DataSource source) {
        return Flyway.configure().dataSource(source).locations("classpath:db/migration").target("434").load();
    }

    private static void insertDefinition(Connection writer) throws SQLException {
        try (var sql = writer.createStatement()) {
            assertThat(sql.executeUpdate("""
                    INSERT INTO semantic_view_versions VALUES
                    ('tenant', 'lake', 'db', 'sales', 1, 'alice', '{"key":"amount"}',
                     repeat('a', 64), 'VALIDATED', NULL, now())
                    """)).isOne();
        }
    }

    private static void publish(Connection writer) throws SQLException {
        try (var sql = writer.createStatement()) {
            assertThat(sql.executeUpdate("""
                    INSERT INTO semantic_view_active_versions VALUES
                    ('tenant', 'lake', 'db', 'sales', 1, 4, 'alice', now())
                    """)).isOne();
        }
    }

    private static void awaitExclusiveLock(Connection writer) throws SQLException {
        long start = System.nanoTime();
        try (var query = writer.prepareStatement("""
                SELECT EXISTS (
                    SELECT 1 FROM pg_locks
                    WHERE relation = 'semantic_view_versions'::regclass
                      AND mode = 'AccessExclusiveLock' AND NOT granted
                      AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))
                """)) {
            while (System.nanoTime() - start < TimeUnit.SECONDS.toNanos(15)) {
                try (var rows = query.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    if (rows.getBoolean(1)) {
                        return;
                    }
                }
            }
        }
        throw new AssertionError("Retirement did not wait for the original publishing transaction");
    }
}

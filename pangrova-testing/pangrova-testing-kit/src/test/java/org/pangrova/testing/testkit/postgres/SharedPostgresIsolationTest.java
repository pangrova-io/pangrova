package org.pangrova.testing.testkit.postgres;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.postgresql.ds.PGSimpleDataSource;

import javax.sql.DataSource;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

/** The complete canonical migration chain includes database-wide, fixed-schema objects. */
class SharedPostgresIsolationTest extends ContainerTestBase {

    @Test
    void twoDefaultMigratedFixturesHaveIndependentFixedSchemas() throws Exception {
        verifyFresh(MigratedPostgres.create(), MigratedPostgres.create());
    }

    @Test
    void anotherLatestFixtureDoesNotInterfereWithTheFirstFixedSchemaUpgrade() throws Exception {
        verifyInitialFixedSchemaUpgrade(MigratedPostgres.create(), SharedPostgres.isolatedDataSource());
    }

    @Test
    void anotherLatestFixtureDoesNotInterfereWithTheVersion199Upgrade() throws Exception {
        verifyUpgrade(MigratedPostgres.create(), SharedPostgres.isolatedDataSource());
    }

    @Test
    void legacyNamedMigratedFixturesUseTheirReturnedDatabaseEndpoints() throws Exception {
        var first = SharedPostgresContainer.migratedDataSource("NAMED.fixture_01234567890123456789012345");
        var second = SharedPostgresContainer.migratedDataSource("NAMED.fixture_01234567890123456789012345");
        verifyNamed(first, second);
    }

    static void verifyNamed(DataSource first, DataSource second) throws Exception {
        verifyFresh(first, second);
        var a = identity(first);
        var b = identity(second);
        assertThat(a.database()).startsWith("test_named_fixture_0123456789_").hasSizeLessThanOrEqualTo(63);
        assertThat(b.database()).startsWith("test_named_fixture_0123456789_").hasSizeLessThanOrEqualTo(63);
        assertThat(a.schema()).isEqualTo(a.database());
        assertThat(b.schema()).isEqualTo(b.database());
    }

    // The same assertions can also qualify the actual database factory inside
    // an independently owned PostgreSQL installation, without container mocks.
    static void verifyFresh(DataSource first, DataSource second) throws Exception {
        verifyLatest(first);
        verifyLatest(second);
        verifyIsolation(first, second);
    }

    static void verifyInitialFixedSchemaUpgrade(DataSource first, DataSource second) throws Exception {
        verifyUpgradeBoundary(first, second, "67", "68", "materialization.objects");
    }

    static void verifyUpgrade(DataSource first, DataSource second) throws Exception {
        verifyUpgradeBoundary(first, second, "198", "199", "materialization.attempt_plan_admissions");
    }

    private static void verifyUpgradeBoundary(DataSource first, DataSource second,
            String previousVersion, String nextVersion, String fixedRelation) throws Exception {
        verifyLatest(first);
        var old = Flyway.configure().dataSource(second).locations("classpath:db/migration")
                .target(previousVersion).load();
        assertThat(old.migrate().migrationsExecuted).isPositive();
        assertThat(relation(second, fixedRelation)).isNull();
        var upgrade = Flyway.configure().dataSource(second).locations("classpath:db/migration")
                .target(nextVersion).load();
        assertThat(upgrade.migrate().migrationsExecuted).isOne();
        upgrade.validate();
        assertThat(relation(second, fixedRelation)).isNotNull();
        var latest = flyway(second);
        latest.migrate();
        verifyLatest(second);
        verifyIsolation(first, second);
    }

    private static Flyway flyway(DataSource source) {
        return Flyway.configure().dataSource(source).locations("classpath:db/migration").load();
    }

    private static void verifyLatest(DataSource source) throws Exception {
        var flyway = flyway(source);
        flyway.validate();
        long applied = Arrays.stream(flyway.info().applied()).filter(info -> info.getVersion() != null).count();
        try (var input = SharedPostgresIsolationTest.class.getClassLoader()
                .getResourceAsStream("META-INF/pangrova/schema-migrations.tsv");
                var reader = new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8))) {
            assertThat(applied).isEqualTo(reader.lines().filter(line -> !line.startsWith("#") && !line.isBlank()).count());
        }
        assertThat(flyway.info().pending()).isEmpty();
        assertThat(flyway.migrate().migrationsExecuted).isZero();
        assertThat(relation(source, "materialization.objects")).isNotNull();
        assertThat(relation(source, "materialization.attempt_plan_admissions")).isNotNull();
    }

    private static void verifyIsolation(DataSource first, DataSource second) throws SQLException {
        var a = identity(first);
        var b = identity(second);
        assertThat(a.database()).isNotEqualTo(b.database());
        assertThat(a.schema()).startsWith("test_").isNotEqualTo(b.schema());
        assertThat(b.schema()).startsWith("test_");
        assertThat(identity(copy((PGSimpleDataSource) first))).isEqualTo(a);
        assertThat(identity(copy((PGSimpleDataSource) second))).isEqualTo(b);

        execute(first, "CREATE TABLE materialization.fixture_isolation_probe (id INTEGER PRIMARY KEY)");
        execute(first, "INSERT INTO materialization.fixture_isolation_probe VALUES (1)");
        assertThat(relation(second, "materialization.fixture_isolation_probe")).isNull();
        execute(second, "CREATE TABLE materialization.fixture_isolation_probe (id INTEGER PRIMARY KEY)");
        execute(second, "INSERT INTO materialization.fixture_isolation_probe VALUES (2)");
        assertThat(scalar(first, "SELECT id FROM materialization.fixture_isolation_probe")).isEqualTo("1");
        assertThat(scalar(second, "SELECT id FROM materialization.fixture_isolation_probe")).isEqualTo("2");
    }

    private record Identity(String database, String schema) {}

    private static Identity identity(DataSource source) throws SQLException {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT current_database(), current_schema()")) {
            assertThat(rows.next()).isTrue();
            return new Identity(rows.getString(1), rows.getString(2));
        }
    }

    private static PGSimpleDataSource copy(PGSimpleDataSource original) {
        var copy = new PGSimpleDataSource();
        copy.setURL(original.getURL());
        copy.setUser(original.getUser());
        copy.setPassword(original.getPassword());
        return copy;
    }

    private static String relation(DataSource source, String name) throws SQLException {
        return scalar(source, "SELECT to_regclass('" + name + "')");
    }

    private static String scalar(DataSource source, String query) throws SQLException {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery(query)) {
            assertThat(rows.next()).isTrue();
            return rows.getString(1);
        }
    }

    private static void execute(DataSource source, String sql) throws SQLException {
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}

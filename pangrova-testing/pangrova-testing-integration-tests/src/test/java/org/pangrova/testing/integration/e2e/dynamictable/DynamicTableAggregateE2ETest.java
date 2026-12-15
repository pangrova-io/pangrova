package org.pangrova.testing.integration.e2e.dynamictable;

import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.types.value.TypedRow;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end test for Dynamic Table aggregate incremental refresh.
 *
 * <p>Verifies that GROUP BY aggregates are correctly maintained through
 * incremental refresh cycles, including rollback on DELETE operations.</p>
 *
 * <p>Validates: Requirement R11</p>
 */
@DisplayName("Dynamic Table Aggregate E2E")
class DynamicTableAggregateE2ETest extends SqlE2ETestBase {

    private static final String CATALOG = "iceberg_catalog";
    private static final String SCHEMA = "default";
    private static final String SOURCE_TABLE = CATALOG + "." + SCHEMA + ".dt_agg_source";
    private static final String DT_NAME = "dt_agg_target";
    private static final String DT_FULL = CATALOG + "." + SCHEMA + "." + DT_NAME;

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(aggregateConnector());
    }

    private static ConnectorTestConfig aggregateConnector() {
        return ConnectorTestConfig.icebergLocal(CATALOG, SCHEMA, icebergWarehouse().toString(),
                java.util.Map.of("type", "jdbc", "uri", pgJdbcUrl(), "jdbc.user", pgUsername(),
                        "jdbc.password", pgPassword(), "jdbc.schema-version", "V1"));
    }

    @BeforeAll
    static void prepareSourceTable() {
        isDockerReady();
        registerTestConnectors(List.of(aggregateConnector()));
        try { sqlRunner.execute("DROP TABLE IF EXISTS " + SOURCE_TABLE); } catch (Exception ignored) { }
        sqlRunner.execute("CREATE TABLE " + SOURCE_TABLE
                + " (id BIGINT, category VARCHAR(50), amount BIGINT, PRIMARY KEY (id) NOT ENFORCED)");
    }

    @Test
    @DisplayName("GROUP BY aggregate reflects INSERT and DELETE through incremental refresh")
    void aggregateIncrementalRefreshWithDeleteRollback() {
        // Initial data: two categories
        sqlRunner.execute("INSERT INTO " + SOURCE_TABLE + " VALUES (1, 'A', 10)");
        sqlRunner.execute("INSERT INTO " + SOURCE_TABLE + " VALUES (2, 'A', 20)");
        sqlRunner.execute("INSERT INTO " + SOURCE_TABLE + " VALUES (3, 'B', 30)");

        // Create DT with GROUP BY aggregate
        sqlRunner.execute("CREATE DYNAMIC TABLE " + DT_FULL
                + " TARGET_LAG = 'PT5M' REFRESH_MODE = INCREMENTAL AS "
                + "SELECT category, SUM(amount) AS total_amount "
                + "FROM " + SOURCE_TABLE + " GROUP BY category");

        // Verify initial aggregates
        List<TypedRow> initial = sqlRunner.execute(
                "SELECT * FROM " + DT_FULL + " ORDER BY category");
        assertThat(initial).hasSize(2);
        assertThat(initial.get(0).getRaw("category")).isEqualTo("A");
        assertThat(((Number) initial.get(0).getRaw("total_amount")).doubleValue())
                .isEqualTo(30.0);
        assertThat(initial.get(1).getRaw("category")).isEqualTo("B");
        assertThat(((Number) initial.get(1).getRaw("total_amount")).doubleValue())
                .isEqualTo(30.0);

        // DELETE one row from category A, then refresh
        sqlRunner.execute("DELETE FROM " + SOURCE_TABLE + " WHERE id = 1");
        sqlRunner.executeDdl("ALTER DYNAMIC TABLE " + DT_FULL + " REFRESH");

        assertThat(sqlRunner.execute("SHOW DYNAMIC TABLES")).anySatisfy(row -> {
            assertThat(row.getString("dt_name")).isEqualTo(DT_FULL);
            assertThat(row.getString("published_refresh_kind")).isEqualTo("INCREMENTAL_AFFECTED_KEY");
        });

        // After refresh, aggregate for A should roll back to 20.0
        List<TypedRow> afterDelete = sqlRunner.execute(
                "SELECT * FROM " + DT_FULL + " WHERE category = 'A'");
        assertThat(afterDelete).hasSize(1);
        assertThat(((Number) afterDelete.get(0).getRaw("total_amount")).doubleValue())
                .isEqualTo(20.0);
    }

    @Test
    @DisplayName("explicit Snapshot CDC refresh matches fresh aggregate across inserts and deletes")
    void explicitSnapshotCdcRefreshMatchesFreshAggregate() {
        String suffix = Long.toHexString(System.nanoTime());
        String source = CATALOG + "." + SCHEMA + ".dt_cdc_source_" + suffix;
        String target = CATALOG + "." + SCHEMA + ".dt_cdc_target_" + suffix;
        String freshSql = "SELECT category, SUM(amount) AS total_amount FROM " + source
                + " GROUP BY category ORDER BY category";
        try {
            sqlRunner.execute("CREATE TABLE " + source
                    + " (id BIGINT, category VARCHAR(50), amount BIGINT, PRIMARY KEY (id) NOT ENFORCED)");
            sqlRunner.execute("INSERT INTO " + source + " VALUES (1, 'A', 10)");
            sqlRunner.execute("INSERT INTO " + source + " VALUES (2, 'A', 20)");
            sqlRunner.execute("INSERT INTO " + source + " VALUES (3, 'B', 30)");
            sqlRunner.execute("CREATE DYNAMIC TABLE " + target
                    + " TARGET_LAG = 'PT5M' REFRESH_MODE = INCREMENTAL INCREMENTAL_STRATEGY = CDC AS "
                    + "SELECT category, SUM(amount) AS total_amount FROM " + source + " GROUP BY category");

            assertThat(targetAggregates(target)).containsExactlyElementsOf(sourceAggregates(source));

            sqlRunner.execute("DELETE FROM " + source + " WHERE id = 1");
            sqlRunner.execute("INSERT INTO " + source + " VALUES (4, 'C', 40)");
            sqlRunner.executeDdl("ALTER DYNAMIC TABLE " + target + " REFRESH");

            assertThat(sqlRunner.execute("SHOW DYNAMIC TABLES")).anySatisfy(row -> {
                assertThat(row.getString("dt_name")).isEqualTo(target);
                assertThat(row.getString("published_refresh_kind")).isEqualTo("INCREMENTAL_CDC");
            });
            assertThat(targetAggregates(target)).containsExactlyElementsOf(sourceAggregates(source));

            sqlRunner.execute("DELETE FROM " + source + " WHERE category = 'B'");
            sqlRunner.executeDdl("ALTER DYNAMIC TABLE " + target + " REFRESH");
            assertThat(targetAggregates(target)).containsExactlyElementsOf(sourceAggregates(source));
        } finally {
            try { sqlRunner.executeDdl("DROP DYNAMIC TABLE " + target); } catch (Exception ignored) { }
            try { sqlRunner.execute("DROP TABLE " + source); } catch (Exception ignored) { }
        }
    }

    private static List<String> sourceAggregates(String table) {
        return sqlRunner.execute("SELECT category, SUM(amount) AS total_amount FROM " + table
                        + " GROUP BY category ORDER BY category").stream()
                .map(row -> row.getString("category") + ":"
                        + ((Number) row.getRaw("total_amount")).doubleValue())
                .toList();
    }

    private static List<String> targetAggregates(String table) {
        return sqlRunner.execute("SELECT category, total_amount FROM " + table
                        + " ORDER BY category").stream()
                .map(row -> row.getString("category") + ":"
                        + ((Number) row.getRaw("total_amount")).doubleValue())
                .toList();
    }
}

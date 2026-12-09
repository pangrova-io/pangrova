package org.pangrova.testing.integration.e2e.velox;

import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.types.value.TypedRow;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * E2E test: Paimon partitioned table with partition pruning.
 *
 * <p>Full pipeline: SQL → Parser → Planner → Substrait → Native →
 * transport → Client.</p>
 *
 * <p>Validates: Requirements R12, R16.6g, R16.7</p>
 */
@DisplayName("Native Paimon Partition E2E")
class NativePaimonPartitionE2ETest extends SqlE2ETestBase {

    private static final String CATALOG = "paimon_catalog";
    private static final String SCHEMA = "default";

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(
                ConnectorTestConfig.paimon(CATALOG, SCHEMA,
                        paimonWarehouse().toString()));
    }

    @BeforeAll
    static void loadTestData() {
        isDockerReady();
        registerTestConnectors(List.of(
                ConnectorTestConfig.paimon(CATALOG, SCHEMA,
                        paimonWarehouse().toString())));

        String fqn = CATALOG + "." + SCHEMA;

        // Drop tables if they exist from a prior test run
        try {
            sqlRunner.execute("DROP TABLE IF EXISTS " + fqn + ".partitioned_paimon");
        } catch (Exception ignored) { }
        try {
            sqlRunner.execute("DROP TABLE IF EXISTS " + fqn + ".bucketed_paimon");
        } catch (Exception ignored) { }

        // Partitioned table by date column (parquet format for Velox compatibility)
        sqlRunner.executeDdl("CREATE TABLE " + fqn + ".partitioned_paimon "
                + "(id BIGINT, value VARCHAR, dt VARCHAR) "
                + "PARTITIONED BY (dt) "
                + "TBLPROPERTIES ('file.format' = 'parquet')");
        sqlRunner.execute("INSERT INTO " + fqn + ".partitioned_paimon (id, value, dt) VALUES "
                + "(1, 'a', '2025-01-01'), (2, 'b', '2025-01-02'), (3, 'c', '2025-01-01')");

        // Bucketed table (parquet format for Velox compatibility)
        sqlRunner.executeDdl("CREATE TABLE " + fqn + ".bucketed_paimon "
                + "(id BIGINT, value VARCHAR) "
                + "TBLPROPERTIES ('bucket' = '4', 'bucket-key' = 'id', "
                + "'file.format' = 'parquet')");
        sqlRunner.execute("INSERT INTO " + fqn + ".bucketed_paimon (id, value) VALUES "
                + "(1, 'x'), (2, 'y'), (3, 'z')");

        // Partitioned + bucketed table (parquet format for Velox compatibility)
        sqlRunner.executeDdl("CREATE TABLE " + fqn + ".partitioned_bucketed_paimon "
                + "(id BIGINT, value VARCHAR, dt VARCHAR) "
                + "PARTITIONED BY (dt) "
                + "TBLPROPERTIES ('bucket' = '2', 'bucket-key' = 'id', "
                + "'file.format' = 'parquet')");
        sqlRunner.execute("INSERT INTO " + fqn + ".partitioned_bucketed_paimon (id, value, dt) VALUES "
                + "(1, 'p', '2025-01-01'), (2, 'q', '2025-01-02')");
    }

    @Test
    @DisplayName("Partition pruning on date column")
    void partitionPruningOnDate() {
        List<TypedRow> rows = sqlRunner.execute(
                "SELECT id, value FROM " + CATALOG + "." + SCHEMA
                + ".partitioned_paimon WHERE dt = '2025-01-01'");
        assertThat(rows).extracting(row -> row.getLong("id")).containsExactlyInAnyOrder(1L, 3L);
        assertThat(rows).extracting(row -> row.getString("value")).containsExactlyInAnyOrder("a", "c");
    }

    @Test
    @DisplayName("Bucket-aware parallel scan")
    void bucketAwareParallelScan() {
        List<TypedRow> rows = sqlRunner.execute(
                "SELECT count(*) AS row_count FROM " + CATALOG + "." + SCHEMA
                + ".bucketed_paimon");
        assertThat(rows).extracting(row -> row.getLong("row_count")).containsExactly(3L);
    }

    @Test
    @DisplayName("Partition + bucket combined pruning")
    void partitionAndBucketCombined() {
        List<TypedRow> rows = sqlRunner.execute(
                "SELECT id, value FROM " + CATALOG + "." + SCHEMA
                + ".partitioned_bucketed_paimon WHERE dt = '2025-01-01'");
        assertThat(rows).extracting(row -> row.getLong("id")).containsExactly(1L);
        assertThat(rows).extracting(row -> row.getString("value")).containsExactly("p");
    }

    @Test
    @DisplayName("Native timestamp partition columns retain signed microseconds")
    void timestampPartitionColumns() {
        String table = CATALOG + "." + SCHEMA + ".timestamp_partitions_" + System.nanoTime();
        sqlRunner.executeDdl("CREATE TABLE " + table
                + " (id BIGINT, event_time TIMESTAMP) PARTITIONED BY (event_time) "
                + "TBLPROPERTIES ('file.format' = 'parquet', 'bucket' = '1', 'bucket-key' = 'id')");
        sqlRunner.execute("INSERT INTO " + table + " VALUES "
                + "(1, TIMESTAMP '1969-12-31 23:59:59.987654'), "
                + "(2, TIMESTAMP '1970-01-01 00:00:00.123456'), "
                + "(3, TIMESTAMP '1970-01-01 00:00:00.123456')");
        var rows = sqlRunner.execute("SELECT id, event_time FROM " + table + " ORDER BY id");
        assertThat(rows).extracting(row -> row.getLong("id")).containsExactly(1L, 2L, 3L);
        assertThat(rows).extracting(row -> row.getTimestamp("event_time")).containsExactly(
                LocalDateTime.parse("1969-12-31T23:59:59.987654"),
                LocalDateTime.parse("1970-01-01T00:00:00.123456"),
                LocalDateTime.parse("1970-01-01T00:00:00.123456"));
        var selected = sqlRunner.execute("SELECT id, event_time FROM " + table
                + " WHERE event_time = TIMESTAMP '1970-01-01 00:00:00.123456' ORDER BY id");
        assertThat(selected).extracting(row -> row.getLong("id")).containsExactly(2L, 3L);
        assertThat(selected).extracting(row -> row.getTimestamp("event_time")).containsOnly(
                LocalDateTime.parse("1970-01-01T00:00:00.123456"));
    }
}

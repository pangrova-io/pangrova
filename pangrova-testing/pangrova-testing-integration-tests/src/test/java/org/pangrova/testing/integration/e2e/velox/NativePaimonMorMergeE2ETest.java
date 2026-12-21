package org.pangrova.testing.integration.e2e.velox;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.RowKind;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.types.value.TypedRow;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

/**
 * E2E test: Paimon MOR merge engine full pipeline.
 *
 * <p>Full pipeline: SQL → Parser → Planner → Substrait → Native →
 * VeloxMergeReader → transport → Client.</p>
 *
 * <p>Validates: Requirements R8, R16.6d, R16.7</p>
 */
@DisplayName("Native Paimon MOR Merge E2E")
class NativePaimonMorMergeE2ETest extends SqlE2ETestBase {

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
            sqlRunner.execute("DROP TABLE IF EXISTS " + fqn + ".mor_deduplicate_table");
        } catch (Exception ignored) {
            // The table is absent in the ordinary fresh fixture.
        }
        try {
            sqlRunner.execute("DROP TABLE IF EXISTS " + fqn + ".mor_partial_update_table");
        } catch (Exception ignored) {
            // The table is absent in the ordinary fresh fixture.
        }

        // DEDUPLICATE merge engine: latest version per primary key
        sqlRunner.executeDdl("CREATE TABLE " + fqn + ".mor_deduplicate_table "
                + "(id BIGINT, value VARCHAR) "
                + "TBLPROPERTIES ('primary-key' = 'id', "
                + "'merge-engine' = 'deduplicate', "
                + "'file.format' = 'parquet')");
        sqlRunner.execute("INSERT INTO " + fqn + ".mor_deduplicate_table (id, value) VALUES "
                + "(1, 'old'), (2, 'keep')");
        sqlRunner.execute("INSERT INTO " + fqn + ".mor_deduplicate_table (id, value) VALUES "
                + "(1, 'new')");

        // PARTIAL_UPDATE merge engine: non-null fields merged
        sqlRunner.executeDdl("CREATE TABLE " + fqn + ".mor_partial_update_table "
                + "(id BIGINT, name VARCHAR, city VARCHAR) "
                + "TBLPROPERTIES ('primary-key' = 'id', "
                + "'merge-engine' = 'partial-update', "
                + "'file.format' = 'parquet')");
        sqlRunner.execute("INSERT INTO " + fqn + ".mor_partial_update_table (id, name, city) VALUES "
                + "(1, 'alice', NULL)");
        sqlRunner.execute("INSERT INTO " + fqn + ".mor_partial_update_table (id, name, city) VALUES "
                + "(1, NULL, 'beijing')");

        // AGGREGATION merge engine: SUM on value column
        sqlRunner.executeDdl("CREATE TABLE " + fqn + ".mor_aggregation_table "
                + "(id BIGINT, amount BIGINT) "
                + "TBLPROPERTIES ('primary-key' = 'id', "
                + "'merge-engine' = 'aggregation', "
                + "'fields.amount.aggregate-function' = 'sum', "
                + "'file.format' = 'parquet')");
        sqlRunner.execute("INSERT INTO " + fqn + ".mor_aggregation_table (id, amount) VALUES "
                + "(1, 10), (2, 20)");
        sqlRunner.execute("INSERT INTO " + fqn + ".mor_aggregation_table (id, amount) VALUES "
                + "(1, 5)");

        // FIRST_ROW merge engine: first occurrence per primary key
        sqlRunner.executeDdl("CREATE TABLE " + fqn + ".mor_first_row_table "
                + "(id BIGINT, value VARCHAR) "
                + "TBLPROPERTIES ('primary-key' = 'id', "
                + "'merge-engine' = 'first-row', "
                + "'changelog-producer' = 'lookup', "
                + "'file.format' = 'parquet')");
        sqlRunner.execute("INSERT INTO " + fqn + ".mor_first_row_table (id, value) VALUES "
                + "(1, 'first'), (2, 'keep')");
        sqlRunner.execute("INSERT INTO " + fqn + ".mor_first_row_table (id, value) VALUES "
                + "(1, 'second')");
    }

    @Test
    @DisplayName("MOR DEDUPLICATE: latest version per primary key")
    void morDeduplicateReturnsLatestVersion() {
        List<TypedRow> rows = sqlRunner.execute(
                "SELECT * FROM " + CATALOG + "." + SCHEMA
                + ".mor_deduplicate_table");
        assertThat(rows).extracting(row -> row.getRaw("id"), row -> row.getRaw("value"))
                .containsExactlyInAnyOrder(tuple(1L, "new"), tuple(2L, "keep"));
        assertThat(sqlRunner.execute("SELECT id FROM " + CATALOG + "." + SCHEMA
                + ".mor_deduplicate_table WHERE value = 'old'")).isEmpty();
        assertThat(sqlRunner.execute("SELECT id FROM " + CATALOG + "." + SCHEMA
                + ".mor_deduplicate_table WHERE value = 'new'"))
                .singleElement().satisfies(row -> assertThat(row.getRaw("id")).isEqualTo(1L));
    }

    @Test
    @DisplayName("MOR PARTIAL_UPDATE: non-null fields merged")
    void morPartialUpdateMergesFields() {
        List<TypedRow> rows = sqlRunner.execute(
                "SELECT * FROM " + CATALOG + "." + SCHEMA
                + ".mor_partial_update_table");
        assertThat(rows).singleElement().satisfies(row -> {
            assertThat(row.getRaw("id")).isEqualTo(1L);
            assertThat(row.getRaw("name")).isEqualTo("alice");
            assertThat(row.getRaw("city")).isEqualTo("beijing");
        });
        assertThat(sqlRunner.execute("SELECT id FROM " + CATALOG + "." + SCHEMA
                + ".mor_partial_update_table WHERE name = 'alice' AND city IS NULL")).isEmpty();
        assertThat(sqlRunner.execute("SELECT id FROM " + CATALOG + "." + SCHEMA
                + ".mor_partial_update_table WHERE name = 'alice' AND city = 'beijing'"))
                .singleElement().satisfies(row -> assertThat(row.getRaw("id")).isEqualTo(1L));
    }

    @Test
    @DisplayName("MOR AGGREGATION: SUM aggregation on value column")
    void morAggregationSumsValues() {
        List<TypedRow> rows = sqlRunner.execute(
                "SELECT * FROM " + CATALOG + "." + SCHEMA
                + ".mor_aggregation_table");
        assertThat(rows).extracting(row -> row.getRaw("id"), row -> row.getRaw("amount"))
                .containsExactlyInAnyOrder(tuple(1L, 15L), tuple(2L, 20L));
        assertThat(sqlRunner.execute("SELECT id FROM " + CATALOG + "." + SCHEMA
                + ".mor_aggregation_table WHERE amount = 10")).isEmpty();
        assertThat(sqlRunner.execute("SELECT id FROM " + CATALOG + "." + SCHEMA
                + ".mor_aggregation_table WHERE amount = 15"))
                .singleElement().satisfies(row -> assertThat(row.getRaw("id")).isEqualTo(1L));
    }

    @Test
    void scalarFloatingCollectionIdentityMatchesPaimonAcrossThreeCommittedFiles() throws Exception {
        var options = new Options();
        options.setString("warehouse", paimonWarehouse().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase(SCHEMA, true);
            for (boolean doubles : new boolean[] {false, true}) {
                String name = "mor_float_collection_" + UUID.randomUUID().toString().replace("-", "");
                var id = Identifier.create(SCHEMA, name);
                var scalar = doubles ? DataTypes.DOUBLE() : DataTypes.FLOAT();
                catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                        .column("a", DataTypes.ARRAY(scalar)).column("m", DataTypes.MAP(scalar.notNull(), DataTypes.BIGINT()))
                        .primaryKey("id").option("bucket", "1").option("file.format", "parquet")
                        .option("merge-engine", "aggregation").option("fields.a.aggregate-function", "collect")
                        .option("fields.m.aggregate-function", "merge_map")
                        .option("aggregation.remove-record-on-delete", "true").build(), false);
                var source = (FileStoreTable) catalog.getTable(id);
                writeFloating(source, GenericRow.of(1L, floatingArray(doubles, -0.0, 0.0, 1.0, 0.0),
                        floatingMap(doubles, new double[] {-0.0, 0.0, 1.0}, new long[] {10, 20, 30})));
                writeFloating(source, GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1L, floatingArray(doubles, 0.0),
                        floatingMap(doubles, new double[] {0.0}, new long[] {20})));
                writeFloating(source, GenericRow.of(1L, floatingArray(doubles, 2.0),
                        floatingMap(doubles, new double[] {0.0, 2.0}, new long[] {21, 40})));
                assertThat(source.newReadBuilder().newScan().plan().splits().stream().map(DataSplit.class::cast)
                        .flatMap(split -> split.dataFiles().stream())).hasSize(3);
                var expectedArray = List.of(floatingValue(doubles, -0.0), floatingValue(doubles, 1.0),
                        floatingValue(doubles, 0.0), floatingValue(doubles, 2.0));
                var expectedMap = Map.of(floatingValue(doubles, -0.0), 10L, floatingValue(doubles, 0.0), 21L,
                        floatingValue(doubles, 1.0), 30L, floatingValue(doubles, 2.0), 40L);
                assertThat(sqlRunner.execute("SELECT id, a, m FROM " + CATALOG + "." + SCHEMA + "." + name))
                        .singleElement().satisfies(row -> {
                            assertThat(row.getLong("id")).isEqualTo(1L);
                            assertThat(row.getRaw("a")).isEqualTo(expectedArray);
                            assertThat(row.getRaw("m")).isEqualTo(expectedMap);
                        });
            }
        }
    }

    @Test
    void rowCollectionRetractionsPreserveSdkFloatingFieldIdentity() throws Exception {
        var options = new Options();
        options.setString("warehouse", paimonWarehouse().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase(SCHEMA, true);
            for (boolean doubles : new boolean[] {false, true}) {
                String name = "mor_row_collection_" + UUID.randomUUID().toString().replace("-", "");
                var id = Identifier.create(SCHEMA, name);
                var scalar = doubles ? DataTypes.DOUBLE() : DataTypes.FLOAT();
                var rowType = RowType.of(new DataType[] {scalar, DataTypes.BIGINT()},
                        new String[] {"sample", "channel"});
                var type = DataTypes.ARRAY(rowType);
                catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                        .column("a", type).column("b", type).primaryKey("id").option("bucket", "1")
                        .option("file.format", "parquet").option("merge-engine", "aggregation")
                        .option("fields.a.aggregate-function", "collect")
                        .option("fields.b.aggregate-function", "nested_update")
                        .option("aggregation.remove-record-on-delete", "true").build(), false);
                var source = (FileStoreTable) catalog.getTable(id);
                var minus = GenericRow.of(floatingValue(doubles, -0.0), 10L);
                var plus = GenericRow.of(floatingValue(doubles, 0.0), 10L);
                var one = GenericRow.of(floatingValue(doubles, 1.0), 20L);
                var two = GenericRow.of(floatingValue(doubles, 2.0), 30L);
                var original = new GenericArray(new Object[] {minus, plus, one, plus});
                var retract = new GenericArray(new Object[] {plus});
                var added = new GenericArray(new Object[] {two});
                writeFloating(source, GenericRow.of(1L, original, original));
                writeFloating(source, GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1L, retract, retract));
                writeFloating(source, GenericRow.of(1L, added, added));
                assertThat(source.newReadBuilder().newScan().plan().splits().stream().map(DataSplit.class::cast)
                        .flatMap(split -> split.dataFiles().stream())).hasSize(3);
                var minusValue = Map.of("sample", floatingValue(doubles, -0.0), "channel", 10L);
                var plusValue = Map.of("sample", floatingValue(doubles, 0.0), "channel", 10L);
                var firstValue = Map.of("sample", floatingValue(doubles, 1.0), "channel", 20L);
                var secondValue = Map.of("sample", floatingValue(doubles, 2.0), "channel", 30L);
                assertThat(sqlRunner.execute("SELECT id, a, b FROM " + CATALOG + "." + SCHEMA + "." + name))
                        .singleElement().satisfies(row -> {
                            assertThat(row.getLong("id")).isEqualTo(1L);
                            assertThat(row.getRaw("a")).isEqualTo(List.of(minusValue, firstValue, plusValue, secondValue));
                            assertThat(row.getRaw("b")).isEqualTo(List.of(minusValue, firstValue, secondValue));
                        });
            }
        }
    }

    private static Object floatingValue(boolean doubles, double value) {
        if (doubles) return Double.valueOf(value);
        return Float.valueOf((float) value);
    }

    private static GenericArray floatingArray(boolean doubles, double... values) {
        return new GenericArray(Arrays.stream(values).mapToObj(value -> floatingValue(doubles, value)).toArray());
    }

    private static GenericMap floatingMap(boolean doubles, double[] keys, long[] values) {
        var map = new LinkedHashMap<Object, Long>();
        for (int index = 0; index < keys.length; index++) {
            map.put(floatingValue(doubles, keys[index]), values[index]);
        }
        return new GenericMap(map);
    }

    private static void writeFloating(FileStoreTable table, GenericRow row) throws Exception {
        var builder = table.newBatchWriteBuilder();
        var spill = Files.createTempDirectory(tempDir, "paimon-floating-collection-");
        try (var io = IOManager.create(spill.toString()); var writer = builder.newWrite().withIOManager(io);
                var commit = builder.newCommit()) {
            writer.write(row);
            commit.commit(writer.prepareCommit());
        }
    }

    @Test
    @DisplayName("MOR FIRST_ROW: first occurrence per primary key")
    void morFirstRowKeepsFirstOccurrence() {
        List<TypedRow> rows = sqlRunner.execute(
                "SELECT * FROM " + CATALOG + "." + SCHEMA
                + ".mor_first_row_table");
        assertThat(rows).extracting(row -> row.getRaw("id"), row -> row.getRaw("value"))
                .containsExactlyInAnyOrder(tuple(1L, "first"), tuple(2L, "keep"));
        assertThat(sqlRunner.execute("SELECT id FROM " + CATALOG + "." + SCHEMA
                + ".mor_first_row_table WHERE value = 'second'")).isEmpty();
        assertThat(sqlRunner.execute("SELECT id FROM " + CATALOG + "." + SCHEMA
                + ".mor_first_row_table WHERE value = 'first'"))
                .singleElement().satisfies(row -> assertThat(row.getRaw("id")).isEqualTo(1L));
    }
}

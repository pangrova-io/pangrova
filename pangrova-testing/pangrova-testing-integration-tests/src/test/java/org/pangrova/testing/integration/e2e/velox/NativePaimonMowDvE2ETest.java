package org.pangrova.testing.integration.e2e.velox;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;
import org.pangrova.types.value.TypedRow;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Official MOW snapshots with genuine SDK deletion vectors consumed by ordinary Native SQL. */
class NativePaimonMowDvE2ETest extends SqlE2ETestBase {
    private static final String CATALOG = "paimon_mow";
    private static final String SCHEMA = "default";
    private static final int ROWS = 1000;

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(ConnectorTestConfig.paimon(CATALOG, SCHEMA, paimonWarehouse().toString()));
    }

    @Test
    void nativeReturnsTheExactLogicalRowsAndEarlierSnapshotAcrossOfficialDeletesAndUpserts() throws Exception {
        var identifier = unique("mow");
        try (var catalog = openCatalog()) {
            create(catalog, identifier, false);
            var originalRows = expected("unpartitioned");
            write(catalog, identifier, originalRows.entrySet().stream()
                    .map(entry -> row(RowKind.INSERT, entry.getKey(), entry.getValue(), null)).toList());
            var original = reload(catalog, identifier).latestSnapshot().orElseThrow();

            write(catalog, identifier, List.of(row(RowKind.UPDATE_AFTER, 1, "updated", null)));
            write(catalog, identifier, List.of(row(RowKind.DELETE, 2, originalRows.get(2), null),
                    row(RowKind.UPDATE_AFTER, 3, "replaced", null)));
            var current = reload(catalog, identifier);
            var selected = current.latestSnapshot().orElseThrow();
            requireActualVisibleVector(current, selected);
            var expected = new LinkedHashMap<>(originalRows);
            expected.put(1, "updated");
            expected.remove(2);
            expected.put(3, "replaced");

            String table = qualified(identifier);
            assertRows(sqlRunner.execute("SELECT id, name FROM " + table + " ORDER BY id"), expected);
            assertRows(sqlRunner.execute("SELECT id, name FROM " + table + " FOR VERSION AS OF "
                    + original.id() + " ORDER BY id"), originalRows);
            var count = sqlRunner.execute("SELECT count(*) AS cnt FROM " + table);
            assertThat(count).hasSize(1);
            assertThat(count.get(0).getLong("cnt")).isEqualTo(ROWS - 1L);
        }
    }

    @Test
    void nativePartitionPruningKeepsOnlyTheQualifiedVisiblePartitionWithDeletionVectors() throws Exception {
        var identifier = unique("mow_partition");
        try (var catalog = openCatalog()) {
            create(catalog, identifier, true);
            var east = expected("east");
            var west = expected("west");
            write(catalog, identifier, east.entrySet().stream()
                    .map(entry -> row(RowKind.INSERT, entry.getKey(), entry.getValue(), "east")).toList());
            write(catalog, identifier, west.entrySet().stream()
                    .map(entry -> row(RowKind.INSERT, entry.getKey(), entry.getValue(), "west")).toList());
            write(catalog, identifier, List.of(row(RowKind.UPDATE_AFTER, 1, "east-next", "east")));
            write(catalog, identifier, List.of(row(RowKind.DELETE, 2, east.get(2), "east"),
                    row(RowKind.UPDATE_AFTER, 3, "east-latest", "east")));
            var current = reload(catalog, identifier);
            requireActualVisibleVector(current, current.latestSnapshot().orElseThrow());
            east.put(1, "east-next");
            east.remove(2);
            east.put(3, "east-latest");

            String from = "SELECT id, name FROM " + qualified(identifier);
            assertRows(sqlRunner.execute(from + " WHERE region = 'east' ORDER BY id"), east);
            assertRows(sqlRunner.execute(from + " WHERE region = 'west' ORDER BY id"), west);
        }
    }

    private static void requireActualVisibleVector(FileStoreTable table, Snapshot snapshot) {
        assertThat(snapshot.indexManifest()).isNotNull();
        var selected = table.copy(Map.of("scan.snapshot-id", Long.toString(snapshot.id())));
        var splits = selected.newReadBuilder().newScan().plan().splits().stream().map(DataSplit.class::cast).toList();
        assertThat(splits).isNotEmpty().allMatch(DataSplit::rawConvertible);
        assertThat(splits.stream().flatMap(split -> split.deletionFiles().stream()).flatMap(List::stream)
                .filter(java.util.Objects::nonNull)).isNotEmpty().allSatisfy(vector -> {
                    assertThat(vector.path()).isNotBlank();
                    assertThat(vector.length()).isPositive();
                });
    }

    private static void assertRows(List<TypedRow> actual, Map<Integer, String> expected) {
        assertThat(actual).hasSize(expected.size());
        var iterator = expected.entrySet().iterator();
        for (var row : actual) {
            var entry = iterator.next();
            assertThat(row.getInt("id")).isEqualTo(entry.getKey());
            assertThat(row.getString("name")).isEqualTo(entry.getValue());
        }
    }

    private static LinkedHashMap<Integer, String> expected(String partition) {
        var result = new LinkedHashMap<Integer, String>();
        for (int i = 1; i <= ROWS; i++) {
            result.put(i, partition + "-" + UUID.nameUUIDFromBytes((partition + i).getBytes(StandardCharsets.UTF_8)));
        }
        return result;
    }

    private static Catalog openCatalog() throws Exception {
        var options = new Options();
        options.setString("warehouse", paimonWarehouse().toString());
        return CatalogFactory.createCatalog(CatalogContext.create(options));
    }

    private static void create(Catalog catalog, Identifier identifier, boolean partitioned) throws Exception {
        catalog.createDatabase(SCHEMA, true);
        var schema = Schema.newBuilder().column("id", DataTypes.INT()).column("name", DataTypes.STRING())
                .option("bucket", "1").option("file.format", "parquet")
                .option("deletion-vectors.enabled", "true").option("deletion-vectors.merge-on-read", "false")
                .option("changelog-producer", "none").option("lookup-wait", "true")
                .option("compaction.min.file-num", "2").option("target-file-size", "16 kb");
        if (partitioned) {
            schema.column("region", DataTypes.STRING()).partitionKeys("region").primaryKey("region", "id");
        } else {
            schema.primaryKey("id");
        }
        catalog.createTable(identifier, schema.build(), false);
    }

    private static void write(Catalog catalog, Identifier identifier, List<GenericRow> rows) throws Exception {
        var builder = reload(catalog, identifier).newBatchWriteBuilder();
        String spool = paimonWarehouse().resolve("mow-spill-" + UUID.randomUUID()).toString();
        try (var io = new IOManagerImpl(spool); var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.withIOManager(io);
            for (var row : rows) writer.write(row);
            commit.commit(writer.prepareCommit());
        }
    }

    private static FileStoreTable reload(Catalog catalog, Identifier identifier) throws Exception {
        catalog.invalidateTable(identifier);
        return (FileStoreTable) catalog.getTable(identifier);
    }

    private static GenericRow row(RowKind kind, int id, String name, String region) {
        var label = BinaryString.fromString(name);
        return region == null ? GenericRow.ofKind(kind, id, label)
                : GenericRow.ofKind(kind, id, label, BinaryString.fromString(region));
    }

    private static Identifier unique(String prefix) {
        return Identifier.create(SCHEMA, prefix + "_" + UUID.randomUUID().toString().replace("-", ""));
    }

    private static String qualified(Identifier identifier) {
        return CATALOG + "." + SCHEMA + "." + identifier.getObjectName();
    }
}

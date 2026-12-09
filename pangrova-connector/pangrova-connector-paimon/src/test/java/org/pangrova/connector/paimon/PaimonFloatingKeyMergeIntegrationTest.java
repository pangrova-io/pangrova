package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Independent official SDK oracle for the Native persisted primary-key order. */
class PaimonFloatingKeyMergeIntegrationTest {
    @TempDir
    Path directory;

    @Test
    void allMergeEnginesKeepDistinctSignedZeroPrimaryKeys() throws Exception {
        var options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            for (boolean single : List.of(true, false)) {
                for (String engine : List.of("deduplicate", "first-row", "partial-update", "aggregation")) {
                    verifyEngine(catalog, single, engine);
                }
            }
        }
    }

    private void verifyEngine(Catalog catalog, boolean single, String engine) throws Exception {
        var id = Identifier.create("db", (single ? "float_" : "double_") + engine.replace('-', '_'));
        var schema = Schema.newBuilder().column("key", single ? DataTypes.FLOAT() : DataTypes.DOUBLE())
                .column("payload", DataTypes.INT()).primaryKey("key").option("bucket", "1")
                .option("file.format", "parquet").option("merge-engine", engine)
                .option("num-sorted-run.compaction-trigger", "5");
        if (engine.equals("aggregation")) {
            schema.option("fields.payload.aggregate-function", "sum");
        }
        catalog.createTable(id, schema.build(), false);
        var table = (FileStoreTable) catalog.getTable(id);
        for (int version = 0; version < 2; version++) {
            var write = table.newBatchWriteBuilder();
            try (var io = new IOManagerImpl(directory.resolve("spill").toString());
                    var writer = write.newWrite(); var commit = write.newCommit()) {
                writer.withIOManager(io);
                double[] keys = {-1.0, -0.0, 0.0, 1.0};
                for (int row = 0; row < keys.length; row++) {
                    Object key = single ? (Object) (float) keys[row] : (Object) keys[row];
                    writer.write(GenericRow.of(key, version * 100 + row));
                }
                commit.commit(writer.prepareCommit());
            }
        }

        var reopened = (FileStoreTable) catalog.getTable(id);
        var read = reopened.newReadBuilder();
        var plan = read.newScan().plan();
        assertThat(plan.splits()).hasSize(1);
        // FIRST_ROW's SDK writer may already materialize the first version.
        // The other three ordinary engines really have two selected LSM files.
        if (!engine.equals("first-row")) {
            var split = (DataSplit) plan.splits().get(0);
            assertThat(split.rawConvertible()).isFalse();
            assertThat(split.dataFiles()).hasSize(2);
        }
        var observed = new LinkedHashMap<Long, Integer>();
        try (var rows = read.newRead().createReader(plan).toCloseableIterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                long bits = single ? Integer.toUnsignedLong(Float.floatToRawIntBits(row.getFloat(0)))
                        : Double.doubleToRawLongBits(row.getDouble(0));
                assertThat(observed.put(bits, row.getInt(1))).isNull();
            }
        }
        long[] keys = single ? new long[]{0xbf800000L, 0x80000000L, 0, 0x3f800000L}
                : new long[]{0xbff0000000000000L, 0x8000000000000000L, 0, 0x3ff0000000000000L};
        var expected = new LinkedHashMap<Long, Integer>();
        for (int row = 0; row < keys.length; row++) {
            int payload = engine.equals("first-row") ? row
                    : engine.equals("aggregation") ? 100 + 2 * row : 100 + row;
            expected.put(keys[row], payload);
        }
        assertThat(observed).containsExactlyEntriesOf(expected);
    }
}

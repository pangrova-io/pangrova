package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.Domain;
import org.pangrova.connector.api.metadata.table.ColumnHandle;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary SQL numeric equality does not distinguish the two IEEE signed zeros. */
class PaimonFloatingZeroPruningIntegrationTest {
    private static final Identifier TABLE = Identifier.create("db", "events");

    @TempDir java.nio.file.Path directory;

    @Test
    void floatZeroPredicatesRetainBothOriginalParquetRepresentations() throws Exception {
        verify("f", 0.0f, -0.0f, -1.0f, 1.0f);
    }

    @Test
    void doubleZeroPredicatesRetainBothOriginalParquetRepresentations() throws Exception {
        verify("d", 0.0d, -0.0d, -1.0d, 1.0d);
    }

    @Test
    void floatFieldReceivesExactDoubleZeroFromApproximateSqlLiteral() throws Exception {
        // Calcite REAL/FLOAT RexLiteral and the neutral split-domain producer use boxed
        // Double zero. Paimon's FLOAT predicate instead requires boxed Float values.
        verify("f", 0.0d, -0.0d, -1.0f, 1.0f);
    }

    @Test
    void doubleFieldAlsoAcceptsExactFloatZeroWithoutConvertingOtherValues() throws Exception {
        verify("d", 0.0f, -0.0f, -1.0d, 1.0d);
    }

    @Test
    void sdkNaNHandlingIsUnchangedByZeroBoundaryNormalization() {
        var type = DataTypes.ROW(DataTypes.FIELD(0, "f", DataTypes.FLOAT()),
                DataTypes.FIELD(1, "d", DataTypes.DOUBLE()));
        var sdk = new PredicateBuilder(type);
        var nan = GenericRow.of(Float.NaN, Double.NaN);
        ColumnHandle f = () -> "f";
        ColumnHandle d = () -> "d";
        assertThat(PaimonFilterBuilder.build(type, () -> Map.of(f, range(0.0f, 0.0f, true, true)))
                .test(nan)).isEqualTo(sdk.equal(0, 0.0f).test(nan));
        assertThat(PaimonFilterBuilder.build(type, () -> Map.of(d, range(-0.0d, null, false, false)))
                .test(nan)).isEqualTo(sdk.greaterThan(1, -0.0d).test(nan));
        assertThat(PaimonFilterBuilder.build(type, () -> Map.of(f, range(Float.NaN, Float.NaN, true, true)))
                .test(nan)).isEqualTo(sdk.equal(0, Float.NaN).test(nan));
        assertThat(PaimonFilterBuilder.build(type, () -> Map.of(d, range(Double.NaN, Double.NaN, true, true)))
                .test(nan)).isEqualTo(sdk.equal(1, Double.NaN).test(nan));
    }

    private void verify(String column, Comparable<?> positiveZero, Comparable<?> negativeZero,
            Comparable<?> negativeOne, Comparable<?> positiveOne) throws Exception {
        try (var catalog = new FileSystemCatalog(new LocalFileIO(), new Path(directory.toString()))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("f", DataTypes.FLOAT()).column("d", DataTypes.DOUBLE())
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("compaction.min.file-num", "1000").build(), false);
            append(catalog, 1L, -1.0f, -1.0d);
            append(catalog, 2L, -0.0f, -0.0d);
            append(catalog, 3L, 0.0f, 0.0d);
            append(catalog, 4L, 1.0f, 1.0d);
            append(catalog, 5L, null, null);
        }
        try (var catalog = new FileSystemCatalog(new LocalFileIO(), new Path(directory.toString()))) {
            var table = reload(catalog);
            var expectedZeroBits = Map.of(2L, List.of((long) Float.floatToRawIntBits(-0.0f),
                            Double.doubleToRawLongBits(-0.0d)),
                    3L, List.of((long) Float.floatToRawIntBits(0.0f), Double.doubleToRawLongBits(0.0d)));
            assertThat(readZeroBits(table)).isEqualTo(expectedZeroBits);
            assertThat(table.newReadBuilder().newScan().plan().splits().stream()
                    .map(DataSplit.class::cast).mapToInt(split -> split.dataFiles().size()).sum()).isEqualTo(5);

            assertMatch(table, column, range(positiveZero, positiveZero, true, true), 2L, 3L);
            assertMatch(table, column, range(negativeZero, negativeZero, true, true), 2L, 3L);
            assertMatch(table, column, range(negativeZero, positiveZero, true, true), 2L, 3L);
            assertMatch(table, column, new Domain.InList(Set.of(positiveZero, positiveOne)), 2L, 3L, 4L);
            assertMatch(table, column, new Domain.InList(Set.of(negativeZero, positiveZero)), 2L, 3L);
            assertMatch(table, column, range(positiveZero, null, true, false), 2L, 3L, 4L);
            assertMatch(table, column, range(null, negativeZero, false, true), 1L, 2L, 3L);
            assertMatch(table, column, range(negativeZero, null, false, false), 4L);
            assertMatch(table, column, range(null, positiveZero, false, false), 1L);
            assertMatch(table, column, new Domain.RangeUnion(List.of(
                    range(positiveZero, positiveZero, true, true),
                    range(positiveOne, positiveOne, true, true))), 2L, 3L, 4L);
            assertMatch(table, column, range(negativeOne, negativeOne, true, true), 1L);
            assertMatch(table, column, new Domain.IsNull(), 5L);
        }
    }

    private static Domain.Range range(Comparable<?> low, Comparable<?> high, boolean includeLow,
            boolean includeHigh) {
        return new Domain.Range(low, high, includeLow, includeHigh);
    }

    private static void assertMatch(FileStoreTable table, String column, Domain domain, Long... expected)
            throws Exception {
        ColumnHandle handle = () -> column;
        Predicate predicate = PaimonFilterBuilder.build(table.rowType(), () -> Map.of(handle, domain));
        assertThat(predicate).as("%s", domain).isNotNull();
        var builder = table.newReadBuilder().withFilter(predicate);
        Set<Long> read = new HashSet<>();
        Set<Long> selected = new HashSet<>();
        try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                read.add(row.getLong(0));
                if (predicate.test(row)) {
                    selected.add(row.getLong(0));
                }
            }
        }
        assertThat(read).as("physical read %s %s", column, domain).contains(expected);
        assertThat(selected).as("%s %s", column, domain).containsExactlyInAnyOrder(expected);
    }

    private static Map<Long, List<Long>> readZeroBits(FileStoreTable table) throws Exception {
        var builder = table.newReadBuilder();
        Map<Long, List<Long>> observed = new HashMap<>();
        try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                if (row.getLong(0) == 2L || row.getLong(0) == 3L) {
                    observed.put(row.getLong(0), List.of((long) Float.floatToRawIntBits(row.getFloat(1)),
                            Double.doubleToRawLongBits(row.getDouble(2))));
                }
            }
        }
        return observed;
    }

    private static void append(FileSystemCatalog catalog, long id, Float f, Double d) throws Exception {
        var writer = reload(catalog).newBatchWriteBuilder();
        try (var data = writer.newWrite(); var commit = writer.newCommit()) {
            data.write(GenericRow.of(id, f, d));
            commit.commit(data.prepareCommit());
        }
    }

    private static FileStoreTable reload(FileSystemCatalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }
}

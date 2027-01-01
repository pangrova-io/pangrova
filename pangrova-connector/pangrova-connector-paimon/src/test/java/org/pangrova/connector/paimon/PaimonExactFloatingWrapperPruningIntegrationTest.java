package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.Domain;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ColumnHandle;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Exact finite cross-wrapper domains must remain exact in the official SDK. */
class PaimonExactFloatingWrapperPruningIntegrationTest {
    private static final Identifier TABLE = Identifier.create("db", "metrics");
    private static final float NEGATIVE = -1.5f;
    private static final float POSITIVE = 1.5f;

    @TempDir java.nio.file.Path directory;

    @Test
    void floatFieldAcceptsExactDoubleLiteralsIncludingFiniteBoundaries() throws Exception {
        writePhysicalTable();
        try (var catalog = openCatalog()) {
            var table = reload(catalog);
            verifyPhysicalValues(table);
            assertMatch(table, "f", equal((double) NEGATIVE), 2L);
            assertMatch(table, "f", equal((double) POSITIVE), 7L);
            assertMatch(table, "f", equal((double) -Float.MAX_VALUE), 1L);
            assertMatch(table, "f", equal((double) Float.MAX_VALUE), 8L);
            assertMatch(table, "f", equal((double) -Float.MIN_VALUE), 3L);
            assertMatch(table, "f", equal((double) Float.MIN_VALUE), 6L);
            assertMatch(table, "f", new Domain.InList(Set.of((double) NEGATIVE, (double) Float.MIN_VALUE)),
                    2L, 6L);
            assertMatch(table, "f", new Domain.Range((double) NEGATIVE, (double) POSITIVE, true, false),
                    2L, 3L, 4L, 5L, 6L);
            assertMatch(table, "f", new Domain.Range((double) POSITIVE, null, false, false), 8L);
            assertMatch(table, "f", new Domain.RangeUnion(List.of(equal((double) NEGATIVE),
                    equal((double) Float.MAX_VALUE))), 2L, 8L);
            assertMatch(table, "f", equal(0.0d), 4L, 5L);
        }
    }

    @Test
    void doubleFieldWidensFiniteFloatLiteralsWithoutMatchingNeighboringDoubleValues() throws Exception {
        writePhysicalTable();
        try (var catalog = openCatalog()) {
            var table = reload(catalog);
            verifyPhysicalValues(table);
            assertMatch(table, "d", equal(NEGATIVE), 2L);
            assertMatch(table, "d", equal(POSITIVE), 7L);
            assertMatch(table, "d", equal(-Float.MAX_VALUE), 1L);
            assertMatch(table, "d", equal(Float.MAX_VALUE), 8L);
            assertMatch(table, "d", equal(-Float.MIN_VALUE), 3L);
            assertMatch(table, "d", equal(Float.MIN_VALUE), 6L);
            assertMatch(table, "d", new Domain.InList(Set.of(NEGATIVE, Float.MIN_VALUE)), 2L, 6L);
            assertMatch(table, "d", new Domain.Range(NEGATIVE, POSITIVE, true, false),
                    2L, 3L, 4L, 5L, 6L, 9L);
            assertMatch(table, "d", new Domain.Range(POSITIVE, null, false, false), 8L, 10L);
            assertMatch(table, "d", new Domain.RangeUnion(List.of(equal(NEGATIVE), equal(Float.MAX_VALUE))),
                    2L, 8L);
            assertMatch(table, "d", equal(-0.0f), 4L, 5L);
        }
    }

    @Test
    void unqualifiedInexactAndNonfiniteWrappersKeepTheirOriginalSdkLiteral() {
        var type = DataTypes.ROW(DataTypes.FIELD(0, "f", DataTypes.FLOAT()),
                DataTypes.FIELD(1, "d", DataTypes.DOUBLE()));
        var sdk = new PredicateBuilder(type);
        ColumnHandle f = () -> "f";
        ColumnHandle d = () -> "d";
        // No implicit narrowing, underflow, overflow or NaN/Infinity recoding.
        for (double value : new double[] {0.1d, Math.nextUp(1.5d), Double.MIN_VALUE, Double.MAX_VALUE,
                Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY}) {
            assertThat(PaimonFilterBuilder.build(type, () -> Map.of(f, equal(value))))
                    .isEqualTo(sdk.equal(0, value));
        }
        for (float value : new float[] {Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY}) {
            assertThat(PaimonFilterBuilder.build(type, () -> Map.of(d, equal(value))))
                    .isEqualTo(sdk.equal(1, value));
        }
    }

    private void writePhysicalTable() throws Exception {
        try (var catalog = openCatalog()) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("f", DataTypes.FLOAT()).column("d", DataTypes.DOUBLE())
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("compaction.min.file-num", "1000").build(), false);
            append(catalog, 1L, -Float.MAX_VALUE, (double) -Float.MAX_VALUE);
            append(catalog, 2L, NEGATIVE, (double) NEGATIVE);
            append(catalog, 3L, -Float.MIN_VALUE, (double) -Float.MIN_VALUE);
            append(catalog, 4L, -0.0f, -0.0d);
            append(catalog, 5L, 0.0f, 0.0d);
            append(catalog, 6L, Float.MIN_VALUE, (double) Float.MIN_VALUE);
            append(catalog, 7L, POSITIVE, (double) POSITIVE);
            append(catalog, 8L, Float.MAX_VALUE, (double) Float.MAX_VALUE);
            // Neighbors are distinct in DOUBLE but not representable in the FLOAT column.
            append(catalog, 9L, null, Math.nextDown((double) POSITIVE));
            append(catalog, 10L, null, Math.nextUp((double) POSITIVE));
            append(catalog, 11L, null, null);
        }
    }

    private static Domain.Range equal(Comparable<?> value) {
        return new Domain.Range(value, value, true, true);
    }

    private static void assertMatch(FileStoreTable table, String column, Domain domain, Long... expected)
            throws Exception {
        ColumnHandle handle = () -> column;
        var predicate = PaimonFilterBuilder.build(table.rowType(), () -> Map.of(handle, domain));
        assertThat(predicate).as("%s", domain).isNotNull();
        var snapshot = table.latestSnapshot().orElseThrow();
        var splits = budget().plan(table, predicate, snapshot);
        Set<Long> read = new HashSet<>();
        Set<Long> selected = new HashSet<>();
        try (var rows = table.newRead().createReader(splits).toCloseableIterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                read.add(row.getLong(0));
                if (predicate.test(row)) {
                    selected.add(row.getLong(0));
                }
            }
        }
        assertThat(read).as("physical read %s %s", column, domain).contains(expected);
        assertThat(selected).as("SDK row matches %s %s", column, domain).containsExactlyInAnyOrder(expected);
    }

    private static void verifyPhysicalValues(FileStoreTable table) throws Exception {
        var snapshot = table.latestSnapshot().orElseThrow();
        var splits = budget().plan(table, null, snapshot);
        assertThat(splits.stream().map(DataSplit.class::cast)
                .mapToInt(split -> split.dataFiles().size()).sum()).isEqualTo(11);
        int seen = 0;
        try (var rows = table.newRead().createReader(splits).toCloseableIterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                long id = row.getLong(0);
                if (id <= 8L) {
                    assertThat(Double.doubleToRawLongBits(row.getDouble(2)))
                            .isEqualTo(Double.doubleToRawLongBits((double) row.getFloat(1)));
                }
                if (id == 3L || id == 6L) {
                    assertThat(Math.abs(row.getFloat(1))).isEqualTo(Float.MIN_VALUE);
                }
                if (id == 1L || id == 8L) {
                    assertThat(Math.abs(row.getFloat(1))).isEqualTo(Float.MAX_VALUE);
                }
                if (id == 9L) {
                    assertThat(row.getDouble(2)).isEqualTo(Math.nextDown((double) POSITIVE));
                }
                if (id == 10L) {
                    assertThat(row.getDouble(2)).isEqualTo(Math.nextUp((double) POSITIVE));
                }
                seen++;
            }
        }
        assertThat(seen).isEqualTo(11);
    }

    private FileSystemCatalog openCatalog() {
        return new FileSystemCatalog(new LocalFileIO(), new Path(directory.toString()));
    }

    private static PaimonScanBudget budget() {
        return new PaimonScanBudget(SplitPlanningBudget.standard(), () -> false, () -> () -> { }, 100);
    }

    private static void append(FileSystemCatalog catalog, long id, Float f, Double d) throws Exception {
        var builder = reload(catalog).newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.write(GenericRow.of(id, f, d));
            commit.commit(writer.prepareCommit());
        }
    }

    private static FileStoreTable reload(FileSystemCatalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }
}

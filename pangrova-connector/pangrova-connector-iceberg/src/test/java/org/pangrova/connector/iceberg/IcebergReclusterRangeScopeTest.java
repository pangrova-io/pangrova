package org.pangrova.connector.iceberg;

import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.pangrova.connector.iceberg.write.IcebergCompactionExecutor;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.PartitionLiteralKind;
import org.pangrova.connector.api.enums.PartitionPredicateOperator;
import org.pangrova.connector.api.clustering.ClusteringMaintenance.PartitionTerm;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergReclusterRangeScopeTest {
    @TempDir Path warehouse;

    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "p_int", Types.IntegerType.get()),
            Types.NestedField.optional(2, "p_date", Types.DateType.get()),
            Types.NestedField.optional(3, "p_decimal", Types.DecimalType.of(9, 2)),
            Types.NestedField.optional(4, "p_text", Types.StringType.get()),
            Types.NestedField.optional(5, "p_float", Types.FloatType.get()));

    @Test
    void typedOrderedRangesSelectOnlyCompleteIdentityPartitionsAndKeepLegacyVersionSeparate() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var catalog = CatalogUtil.buildIcebergCatalog("range-scope",
                Map.of("type", "hadoop", "warehouse", warehouse.toString()),
                new org.apache.hadoop.conf.Configuration());
        try {
            ((SupportsNamespaces) catalog).createNamespace(Namespace.of("db"));
            var spec = PartitionSpec.builderFor(SCHEMA).identity("p_int").identity("p_date")
                    .identity("p_decimal").identity("p_text").identity("p_float").build();
            var table = catalog.createTable(TableIdentifier.of("db", "scope"), SCHEMA, spec,
                    Map.of("format-version", "2"));
            // Actual Parquet files and SDK manifest graph, not synthetic partition metadata.
            append(table, "inside", 1, "2026-01-02", "10.00", "yes");
            append(table, "inside-second", 2, "2026-01-03", "19.99", "yes");
            append(table, "outside-int", 3, "2026-01-02", "10.00", "yes");
            append(table, "outside-date", 1, "2025-12-31", "10.00", "yes");
            append(table, "outside-decimal", 1, "2026-01-02", "20.00", "yes");
            append(table, "outside-text", 1, "2026-01-02", "10.00", "no");
            append(table, "outside-null", null, "2026-01-02", "10.00", "yes");
            var terms = List.of(
                    term("p_int", PartitionLiteralKind.INTEGER, "0", PartitionPredicateOperator.GREATER_THAN_OR_EQUAL),
                    term("p_int", PartitionLiteralKind.INTEGER, "3", PartitionPredicateOperator.LESS_THAN),
                    term("p_date", PartitionLiteralKind.DATE, "2026-01-01", PartitionPredicateOperator.GREATER_THAN_OR_EQUAL),
                    term("p_date", PartitionLiteralKind.DATE, "2026-01-03", PartitionPredicateOperator.LESS_THAN_OR_EQUAL),
                    term("p_decimal", PartitionLiteralKind.DECIMAL, "10.0", PartitionPredicateOperator.GREATER_THAN_OR_EQUAL),
                    term("p_decimal", PartitionLiteralKind.INTEGER, "20", PartitionPredicateOperator.LESS_THAN),
                    new PartitionTerm("p_text", PartitionLiteralKind.STRING, "yes"));
            var token = IcebergReclusterScope.bind(table, "revision", terms);
            assertThat(token).startsWith("p2:");
            var reversed = new ArrayList<>(terms);
            Collections.reverse(reversed);
            assertThat(IcebergReclusterScope.bind(table, "revision", reversed)).isEqualTo(token);
            assertThat(IcebergReclusterScope.current("revision", token)).isTrue();
            assertThat(IcebergReclusterScope.current("other", token)).isFalse();
            var scope = IcebergReclusterScope.filter(table, "revision", token);
            try (var tasks = table.newScan().filter(scope).planFiles()) {
                assertThat(tasks).hasSize(2).allSatisfy(task -> {
                    assertThat(task.residual().op()).isEqualTo(Expression.Operation.TRUE);
                    assertThat(task.file().path().toString()).contains("/inside");
                });
            }
            long before = table.currentSnapshot().snapshotId();
            var outside = new ArrayList<String>();
            try (var tasks = table.newScan().planFiles()) {
                for (var task : tasks) {
                    var path = task.file().path().toString();
                    if (path.contains("/outside")) outside.add(path);
                }
            }
            table.replaceSortOrder().asc("p_float", NullOrder.NULLS_LAST).commit();
            table.refresh();
            var attempt = java.util.UUID.randomUUID();
            var staged = IcebergCompactionExecutor.stageRecluster(table, table.sortOrder(), attempt,
                    rows -> IcebergCompactionExecutor.sortBySortOrder(rows, table.sortOrder(), table.schema()),
                    () -> {}, scope);
            assertThat(staged).hasSize(2);
            assertThat(IcebergCompactionExecutor.publishRecluster(table, table.sortOrder(),
                    java.util.UUID.randomUUID(), "typed-range", attempt, staged, scope)).isTrue();
            try (var tasks = table.newScan().planFiles()) {
                assertThat(tasks).hasSize(7);
                var paths = new ArrayList<String>();
                for (var task : tasks) paths.add(task.file().path().toString());
                assertThat(paths).containsAll(outside).noneMatch(path -> path.contains("/inside"));
            }
            try (var tasks = table.newScan().useSnapshot(before).planFiles()) {
                assertThat(tasks).hasSize(7);
            }
            assertThat(readRows(table, before)).containsExactlyInAnyOrderElementsOf(
                    readRows(table, table.currentSnapshot().snapshotId()));
            var equality = IcebergReclusterScope.bind(table, "revision",
                    List.of(new PartitionTerm("p_text", PartitionLiteralKind.STRING, "yes")));
            assertThat(equality).startsWith("p1:");
            assertThat(IcebergReclusterScope.current("revision", equality)).isTrue();
            assertThatThrownBy(() -> IcebergReclusterScope.filter(table, "revision", token + "="))
                    .isInstanceOf(IllegalArgumentException.class);
            assertIncompatibleVersionsRejectLegacyNumericRange(table, token);
            assertThatThrownBy(() -> IcebergReclusterScope.filter(table, "revision", "p3:" + token.substring(3)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> IcebergReclusterScope.bind(table, "revision", List.of(
                    term("p_text", PartitionLiteralKind.STRING, "a", PartitionPredicateOperator.GREATER_THAN))))
                    .hasMessageContaining("identity partition scope");
            assertThatThrownBy(() -> IcebergReclusterScope.bind(table, "revision", List.of(
                    term("p_float", PartitionLiteralKind.DECIMAL, "0.1", PartitionPredicateOperator.GREATER_THAN))))
                    .hasMessageContaining("identity partition scope");
            assertThatThrownBy(() -> IcebergReclusterScope.bind(table, "revision", List.of(
                    term("p_int", PartitionLiteralKind.INTEGER, "2147483648", PartitionPredicateOperator.GREATER_THAN))))
                    .isInstanceOf(ArithmeticException.class);
            assertThatThrownBy(() -> IcebergReclusterScope.bind(table, "revision", List.of(
                    term("p_decimal", PartitionLiteralKind.DECIMAL, "10.001", PartitionPredicateOperator.GREATER_THAN))))
                    .isInstanceOf(ArithmeticException.class);
            var transformed = catalog.createTable(TableIdentifier.of("db", "transformed"), SCHEMA,
                    PartitionSpec.builderFor(SCHEMA).bucket("p_int", 4).build());
            assertThatThrownBy(() -> IcebergReclusterScope.bind(transformed, "revision", List.of(
                    term("p_int", PartitionLiteralKind.INTEGER, "0", PartitionPredicateOperator.GREATER_THAN))))
                    .hasMessageContaining("Transformed RECLUSTER");
        } finally {
            if (catalog instanceof AutoCloseable closeable) closeable.close();
        }
    }

    private static List<List<Object>> readRows(Table table, long snapshot) throws java.io.IOException {
        var rows = new ArrayList<List<Object>>();
        try (var tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var task : tasks) {
                try (CloseableIterable<Record> reader = Parquet.read(table.io().newInputFile(task.file().path().toString()))
                        .project(table.schema()).createReaderFunc(fs -> GenericParquetReaders.buildReader(table.schema(), fs))
                        .build()) {
                    reader.forEach(row -> rows.add(java.util.Arrays.asList(row.getField("p_int"),
                            row.getField("p_date"), row.getField("p_decimal"), row.getField("p_text"),
                            row.getField("p_float"))));
                }
            }
        }
        return rows;
    }

    private static void assertIncompatibleVersionsRejectLegacyNumericRange(Table table, String token) {
        assertThatThrownBy(() -> IcebergReclusterScope.filter(table, "revision", "p6:" + token.substring(3)))
                .hasMessageContaining("metadata changed");
        assertThatThrownBy(() -> IcebergReclusterScope.filter(table, "revision", "p5:" + token.substring(3)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("identity partition scope");
    }

    private static PartitionTerm term(String column, PartitionLiteralKind kind, String value, PartitionPredicateOperator operator) {
        return new PartitionTerm(column, kind, value, operator);
    }

    private static void append(Table table, String name, Integer id, String day, String decimal, String text)
            throws java.io.IOException {
        var partition = new PartitionData(table.spec().partitionType());
        partition.set(0, id);
        partition.set(1, Math.toIntExact(LocalDate.parse(day).toEpochDay()));
        partition.set(2, new BigDecimal(decimal));
        partition.set(3, text);
        partition.set(4, 1.25f);
        var row = GenericRecord.create(table.schema());
        row.setField("p_int", id);
        row.setField("p_date", LocalDate.parse(day));
        row.setField("p_decimal", new BigDecimal(decimal));
        row.setField("p_text", text);
        row.setField("p_float", 1.25f);
        var output = table.io().newOutputFile(table.location() + "/data/" + name + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).withPartition(partition).build();
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }
}

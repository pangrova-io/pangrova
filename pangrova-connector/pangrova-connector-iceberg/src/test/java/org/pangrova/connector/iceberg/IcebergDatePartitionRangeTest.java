package org.pangrova.connector.iceberg;

import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.PartitionLiteralKind;
import org.pangrova.connector.api.enums.PartitionPredicateOperator;
import org.pangrova.connector.api.clustering.ClusteringMaintenance.PartitionTerm;
import org.pangrova.connector.iceberg.write.IcebergCompactionExecutor;

import java.io.IOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergDatePartitionRangeTest {
    @TempDir Path warehouse;

    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "event_date", Types.DateType.get()),
            Types.NestedField.optional(2, "payload", Types.StringType.get()));

    @Test
    void actualYearMonthDayAlignedHalfOpenRangesRewriteOnlyCompletePartitions() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var catalog = CatalogUtil.buildIcebergCatalog("date-scope",
                Map.of("type", "hadoop", "warehouse", warehouse.toString()),
                new org.apache.hadoop.conf.Configuration());
        try {
            ((SupportsNamespaces) catalog).createNamespace(Namespace.of("db"));
            for (var test : List.of(
                    new Case("year", PartitionSpec.builderFor(SCHEMA).year("event_date").build(),
                            Transforms.<Integer>year(), "2024-01-01", "2025-01-01", "2024-02-29", "2024-12-31"),
                    new Case("month", PartitionSpec.builderFor(SCHEMA).month("event_date").build(),
                            Transforms.<Integer>month(), "2024-02-01", "2024-03-01", "2024-02-01", "2024-02-29"),
                    new Case("day", PartitionSpec.builderFor(SCHEMA).day("event_date").build(),
                            Transforms.<Integer>day(), "2024-02-29", "2024-03-01", "2024-02-29", "2024-02-29"))) {
                var table = catalog.createTable(TableIdentifier.of("db", test.name()), SCHEMA, test.spec(),
                        Map.of("format-version", "2"));
                var lower = LocalDate.parse(test.lower());
                var upper = LocalDate.parse(test.upper());
                write(table, test.transform(), lower.minusDays(1), "outside-before");
                write(table, test.transform(), LocalDate.parse(test.first()), "inside-first");
                write(table, test.transform(), LocalDate.parse(test.second()), "inside-second");
                write(table, test.transform(), upper, "outside-after");
                write(table, test.transform(), null, "outside-null");
                long before = table.currentSnapshot().snapshotId();

                var token = IcebergReclusterScope.bind(table, "revision", range(test.lower(), test.upper()));
                assertThat(token).startsWith("p3:");
                assertThat(IcebergReclusterScope.current("revision", token)).isTrue();
                assertThatThrownBy(() -> IcebergReclusterScope.filter(table, "revision", "p2:" + token.substring(3)))
                        .isInstanceOf(IllegalArgumentException.class);
                var selected = IcebergReclusterScope.filter(table, "revision", token);
                try (var tasks = table.newScan().filter(selected).planFiles()) {
                    assertThat(tasks).hasSize(2).allSatisfy(task -> {
                        assertThat(task.residual().op()).isEqualTo(Expression.Operation.TRUE);
                        assertThat(task.file().path().toString()).contains("/inside");
                    });
                }
                var outside = outsidePaths(table);
                table.replaceSortOrder().asc("payload", NullOrder.NULLS_LAST).commit();
                table.refresh();
                var attempt = UUID.randomUUID();
                var staged = IcebergCompactionExecutor.stageRecluster(table, table.sortOrder(), attempt,
                        rows -> IcebergCompactionExecutor.sortBySortOrder(rows, table.sortOrder(), table.schema()),
                        () -> {}, selected);
                assertThat(staged).hasSize(1);
                assertThat(IcebergCompactionExecutor.publishRecluster(table, table.sortOrder(),
                        UUID.randomUUID(), "date-range", attempt, staged, selected)).isTrue();
                table.refresh();
                assertThat(outsidePaths(table)).containsExactlyInAnyOrderElementsOf(outside);
                assertThat(readRows(table, before)).containsExactlyInAnyOrderElementsOf(
                        readRows(table, table.currentSnapshot().snapshotId()));
                try (var tasks = table.newScan().useSnapshot(before).planFiles()) {
                    assertThat(tasks).hasSize(5);
                }
                try (var tasks = table.newScan().planFiles()) {
                    assertThat(tasks).hasSize(4);
                }
            }
        } finally {
            if (catalog instanceof AutoCloseable closeable) closeable.close();
        }
    }

    @Test
    void unsupportedBoundariesFailEvenIfTableHasNoFiles() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var catalog = CatalogUtil.buildIcebergCatalog("date-unsupported",
                Map.of("type", "hadoop", "warehouse", warehouse.toString()),
                new org.apache.hadoop.conf.Configuration());
        try {
            ((SupportsNamespaces) catalog).createNamespace(Namespace.of("db"));
            var month = catalog.createTable(TableIdentifier.of("db", "month"), SCHEMA,
                    PartitionSpec.builderFor(SCHEMA).month("event_date").build());
            for (var bounds : List.of(range("2024-02-15", "2024-03-01"),
                    range("2024-02-01", "2024-03-15"),
                    range("1969-12-01", "1970-01-01"),
                    // Aligned civil dates, but the SDK's historical compatibility projections differ.
                    range("1970-02-01", "1970-03-01"),
                    range("2024-03-01", "2024-03-01"),
                    List.of(term("2024-02-01", PartitionPredicateOperator.GREATER_THAN_OR_EQUAL)),
                    List.of(term("2024-02-01", PartitionPredicateOperator.GREATER_THAN_OR_EQUAL),
                            term("2024-02-29", PartitionPredicateOperator.LESS_THAN_OR_EQUAL)),
                    List.of(new PartitionTerm("event_date", PartitionLiteralKind.NULL, "")))) {
                assertThatThrownBy(() -> IcebergReclusterScope.bind(month, "revision", bounds))
                        .hasMessageContaining("exactly aligned");
            }
            var bucket = catalog.createTable(TableIdentifier.of("db", "bucket"), SCHEMA,
                    PartitionSpec.builderFor(SCHEMA).bucket("event_date", 16).build());
            assertThatThrownBy(() -> IcebergReclusterScope.bind(bucket, "revision",
                    range("2024-02-01", "2024-03-01"))).hasMessageContaining("exactly aligned");
            var timestampSchema = new Schema(Types.NestedField.optional(1, "event_date",
                    Types.TimestampType.withoutZone()));
            var timestamp = catalog.createTable(TableIdentifier.of("db", "hour"), timestampSchema,
                    PartitionSpec.builderFor(timestampSchema).hour("event_date").build());
            assertThatThrownBy(() -> IcebergReclusterScope.bind(timestamp, "revision",
                    range("2024-02-01", "2024-03-01"))).isInstanceOf(IllegalArgumentException.class);
        } finally {
            if (catalog instanceof AutoCloseable closeable) closeable.close();
        }
    }

    @Test
    void oldPartitionSpecificationsCannotBeSilentlyRewrittenUnderNewAlignedScope() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var catalog = CatalogUtil.buildIcebergCatalog("date-evolution",
                Map.of("type", "hadoop", "warehouse", warehouse.toString()),
                new org.apache.hadoop.conf.Configuration());
        try {
            ((SupportsNamespaces) catalog).createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "events"), SCHEMA,
                    PartitionSpec.builderFor(SCHEMA).identity("event_date").build(), Map.of("format-version", "2"));
            write(table, Transforms.<Integer>identity(), LocalDate.parse("2024-02-10"), "old-spec");
            table.updateSpec().removeField("event_date")
                    .addField(org.apache.iceberg.expressions.Expressions.month("event_date")).commit();
            table.refresh();
            write(table, Transforms.<Integer>month(), LocalDate.parse("2024-02-20"), "current-spec");
            table.replaceSortOrder().asc("payload", NullOrder.NULLS_LAST).commit();
            table.refresh();
            long before = table.currentSnapshot().snapshotId();
            var token = IcebergReclusterScope.bind(table, "revision", range("2024-02-01", "2024-03-01"));
            var selected = IcebergReclusterScope.filter(table, "revision", token);
            assertThatThrownBy(() -> IcebergCompactionExecutor.stageRecluster(table, table.sortOrder(),
                    UUID.randomUUID(), ignored -> {}, () -> {}, selected)).hasMessageContaining("current partition spec");
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(before);
            try (var tasks = table.newScan().planFiles()) {
                assertThat(tasks).hasSize(2);
            }
        } finally {
            if (catalog instanceof AutoCloseable closeable) closeable.close();
        }
    }

    private record Case(String name, PartitionSpec spec, Transform<Integer, Integer> transform,
                        String lower, String upper, String first, String second) {}

    private static List<PartitionTerm> range(String lower, String upper) {
        return List.of(term(lower, PartitionPredicateOperator.GREATER_THAN_OR_EQUAL),
                term(upper, PartitionPredicateOperator.LESS_THAN));
    }

    private static PartitionTerm term(String value, PartitionPredicateOperator operator) {
        return new PartitionTerm("event_date", PartitionLiteralKind.DATE, value, operator);
    }

    private static void write(Table table, Transform<Integer, Integer> transform, LocalDate date, String payload)
            throws IOException {
        var partition = new PartitionData(table.spec().partitionType());
        partition.set(0, date == null ? null : transform.bind(Types.DateType.get())
                .apply(Math.toIntExact(date.toEpochDay())));
        var row = GenericRecord.create(table.schema());
        row.setField("event_date", date);
        row.setField("payload", payload);
        var output = table.io().newOutputFile(table.location() + "/data/" + payload + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).withPartition(partition).build();
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static List<String> outsidePaths(Table table) throws IOException {
        var paths = new ArrayList<String>();
        try (var tasks = table.newScan().planFiles()) {
            for (var task : tasks) {
                var path = task.file().path().toString();
                if (path.contains("/outside")) paths.add(path);
            }
        }
        return paths;
    }

    private static List<List<Object>> readRows(Table table, long snapshot) throws IOException {
        var rows = new ArrayList<List<Object>>();
        try (var tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var task : tasks) {
                try (CloseableIterable<Record> reader = Parquet.read(table.io().newInputFile(task.file().path().toString()))
                        .project(table.schema()).createReaderFunc(fs -> GenericParquetReaders.buildReader(table.schema(), fs))
                        .build()) {
                    reader.forEach(row -> rows.add(java.util.Arrays.asList(
                            row.getField("event_date"), row.getField("payload"))));
                }
            }
        }
        return rows;
    }
}

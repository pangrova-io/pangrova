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
import org.apache.iceberg.util.DateTimeUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.pangrova.connector.api.enums.PartitionLiteralKind;
import org.pangrova.connector.api.enums.PartitionPredicateOperator;
import org.pangrova.connector.api.clustering.ClusteringMaintenance.PartitionTerm;
import org.pangrova.connector.iceberg.write.IcebergCompactionExecutor;

import java.io.IOException;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergTimestampPartitionRangeTest {
    @TempDir Path warehouse;

    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "event_time", Types.TimestampType.withoutZone()),
            Types.NestedField.optional(2, "payload", Types.StringType.get()));

    @Test
    @ResourceLock(value = "java.util.TimeZone", mode = ResourceAccessMode.READ_WRITE)
    void realTimezoneFreeYearMonthDayScopesPreserveExactMicrosecondRows() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var savedZone = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("Asia/Kathmandu"));
        org.apache.iceberg.catalog.Catalog catalog = null;
        try {
            catalog = CatalogUtil.buildIcebergCatalog("timestamp-scope",
                    Map.of("type", "hadoop", "warehouse", warehouse.toString()),
                    new org.apache.hadoop.conf.Configuration());
            ((SupportsNamespaces) catalog).createNamespace(Namespace.of("db"));
            for (var test : List.of(
                    new Case("year", PartitionSpec.builderFor(SCHEMA).year("event_time").build(),
                            Transforms.<Long>year(), "2024-01-01T00:00:00", "2025-01-01T00:00:00"),
                    new Case("month", PartitionSpec.builderFor(SCHEMA).month("event_time").build(),
                            Transforms.<Long>month(), "2024-02-01T00:00:00", "2024-03-01T00:00:00"),
                    new Case("day", PartitionSpec.builderFor(SCHEMA).day("event_time").build(),
                            Transforms.<Long>day(), "2024-02-29T00:00:00", "2024-03-01T00:00:00"))) {
                var table = catalog.createTable(TableIdentifier.of("db", test.name()), SCHEMA, test.spec(),
                        Map.of("format-version", "2"));
                var lower = LocalDateTime.parse(test.lower());
                var upper = LocalDateTime.parse(test.upper());
                write(table, test.transform(), lower.minusNanos(1000), "outside-before");
                write(table, test.transform(), lower, "inside-first");
                write(table, test.transform(), upper.minusNanos(1000), "inside-last");
                write(table, test.transform(), upper, "outside-after");
                write(table, test.transform(), null, "outside-null");
                long before = table.currentSnapshot().snapshotId();

                var token = IcebergReclusterScope.bind(table, "revision", range(test.lower(), test.upper()));
                assertThat(token).startsWith("p4:");
                assertThat(IcebergReclusterScope.current("revision", token)).isTrue();
                assertThatThrownBy(() -> IcebergReclusterScope.filter(table, "revision", "p3:" + token.substring(3)))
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
                        UUID.randomUUID(), "timestamp-range", attempt, staged, selected)).isTrue();
                table.refresh();
                assertThat(outsidePaths(table)).containsExactlyInAnyOrderElementsOf(outside);
                assertThat(readRows(table, before)).containsExactlyInAnyOrderElementsOf(
                        readRows(table, table.currentSnapshot().snapshotId()));
                assertThat(readRows(table, table.currentSnapshot().snapshotId()))
                        .contains(java.util.Arrays.asList(upper.minusNanos(1000), "inside-last"));
            }
        } finally {
            TimeZone.setDefault(savedZone);
            if (catalog instanceof AutoCloseable closeable) closeable.close();
        }
    }

    @Test
    void timestampAuthorityRejectsUnalignedZoneNanoHourAndHistoricalUncertainty() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var catalog = CatalogUtil.buildIcebergCatalog("timestamp-unsupported",
                Map.of("type", "hadoop", "warehouse", warehouse.toString()),
                new org.apache.hadoop.conf.Configuration());
        try {
            ((SupportsNamespaces) catalog).createNamespace(Namespace.of("db"));
            var month = catalog.createTable(TableIdentifier.of("db", "month"), SCHEMA,
                    PartitionSpec.builderFor(SCHEMA).month("event_time").build());
            for (var bounds : List.of(
                    range("2024-02-01T00:00:00.000001", "2024-03-01T00:00:00"),
                    range("2024-02-01T00:00:00", "2024-03-01T00:00:00.000001"),
                    range("2024-02-01T00:00:00.000000001", "2024-03-01T00:00:00"),
                    range("1969-12-01T00:00:00", "1970-01-01T00:00:00"),
                    range("1970-02-01T00:00:00", "1970-03-01T00:00:00"),
                    List.of(term("2024-02-01T00:00:00", PartitionPredicateOperator.GREATER_THAN_OR_EQUAL)))) {
                assertThatThrownBy(() -> IcebergReclusterScope.bind(month, "revision", bounds))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> IcebergReclusterScope.bind(month, "revision",
                    range("2024-02-01T00:00:00+00:00", "2024-03-01T00:00:00")))
                    .isInstanceOf(java.time.format.DateTimeParseException.class);
            var identity = catalog.createTable(TableIdentifier.of("db", "identity"), SCHEMA,
                    PartitionSpec.builderFor(SCHEMA).identity("event_time").build());
            assertThat(IcebergReclusterScope.bind(identity, "revision",
                    List.of(new PartitionTerm("event_time", PartitionLiteralKind.NULL, "")))).startsWith("p1:");
            assertThat(IcebergReclusterScope.bind(identity, "revision",
                    range("2024-02-01T00:00:00", "2024-03-01T00:00:00"))).startsWith("p5:");
            var hour = catalog.createTable(TableIdentifier.of("db", "hour"), SCHEMA,
                    PartitionSpec.builderFor(SCHEMA).hour("event_time").build());
            // Pinned SDK hour result is int and wraps at the upper microsecond domain.
            assertThat(Transforms.<Long>hour().bind(Types.TimestampType.withoutZone()).apply(Long.MAX_VALUE))
                    .isNegative();
            assertThatThrownBy(() -> IcebergReclusterScope.bind(hour, "revision",
                    range("2024-02-01T00:00:00", "2024-02-01T01:00:00")))
                    .hasMessageContaining("exactly aligned");
            for (var unsupported : List.<org.apache.iceberg.types.Type>of(Types.TimestampType.withZone(),
                    Types.TimestampNanoType.withoutZone())) {
                var schema = new Schema(Types.NestedField.optional(1, "event_time", unsupported));
                var table = catalog.createTable(TableIdentifier.of("db", unsupported.typeId().name().toLowerCase(
                        java.util.Locale.ROOT)), schema, PartitionSpec.builderFor(schema).day("event_time").build(),
                        Map.of("format-version", "3"));
                assertThatThrownBy(() -> IcebergReclusterScope.bind(table, "revision",
                        range("2024-02-01T00:00:00", "2024-03-01T00:00:00")))
                        .isInstanceOf(IllegalArgumentException.class);
            }
        } finally {
            if (catalog instanceof AutoCloseable closeable) closeable.close();
        }
    }

    private record Case(String name, PartitionSpec spec, Transform<Long, Integer> transform,
                        String lower, String upper) {}

    private static List<PartitionTerm> range(String lower, String upper) {
        return List.of(term(lower, PartitionPredicateOperator.GREATER_THAN_OR_EQUAL),
                term(upper, PartitionPredicateOperator.LESS_THAN));
    }

    private static PartitionTerm term(String value, PartitionPredicateOperator operator) {
        return new PartitionTerm("event_time", PartitionLiteralKind.TIMESTAMP, value, operator);
    }

    private static void write(Table table, Transform<Long, Integer> transform, LocalDateTime value, String payload)
            throws IOException {
        var partition = new PartitionData(table.spec().partitionType());
        partition.set(0, value == null ? null : transform.bind(Types.TimestampType.withoutZone())
                .apply(DateTimeUtil.microsFromTimestamp(value)));
        var row = GenericRecord.create(table.schema());
        row.setField("event_time", value);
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
                            row.getField("event_time"), row.getField("payload"))));
                }
            }
        }
        return rows;
    }
}

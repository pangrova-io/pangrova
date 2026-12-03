package org.pangrova.connector.iceberg;

import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.parquet.Parquet;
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

/** Exact identity partition selection over actual Iceberg Parquet, including signed microseconds. */
class IcebergTimestampIdentityScopeTest {
    private static final String REVISION = "revision";
    private static final String TIME = "event_time";
    private static final String BEFORE = "1969-12-31T23:59:59.999998";
    private static final String LOWER = "1969-12-31T23:59:59.999999";
    private static final String UPPER = "1970-01-01T00:00:00.000001";
    private static final String AFTER = "1970-01-01T00:00:00.000002";
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, TIME, Types.TimestampType.withoutZone()),
            Types.NestedField.optional(2, "payload", Types.StringType.get()));

    @TempDir Path warehouse;

    @Test
    @ResourceLock(value = "java.util.TimeZone", mode = ResourceAccessMode.READ_WRITE)
    void signedMicrosecondsEqualityAndOrderedBoundsSelectOnlyWholePartitions() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var originalZone = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("Asia/Kathmandu"));
        Catalog catalog = null;
        try {
            catalog = open();
            var table = create(catalog, "identity", SCHEMA, PartitionSpec.builderFor(SCHEMA).identity(TIME).build());
            append(table, BEFORE, "outside-before");
            append(table, LOWER, "inside-low-a");
            append(table, LOWER, "inside-low-b");
            append(table, UPPER, "inside-high-a");
            append(table, UPPER, "inside-high-b");
            append(table, AFTER, "outside-after");
            append(table, null, "outside-null");
            long initial = table.currentSnapshot().snapshotId();
            var range = List.of(term(LOWER, PartitionPredicateOperator.GREATER_THAN_OR_EQUAL),
                    term(UPPER, PartitionPredicateOperator.LESS_THAN_OR_EQUAL));
            var rangeToken = scope(table, range);
            assertThat(rangeToken).startsWith("p5:");
            assertThat(scope(table, List.of(range.get(1), range.get(0)))).isEqualTo(rangeToken);
            assertThat(paths(table, filter(table, rangeToken))).containsExactlyInAnyOrder(
                    "inside-low-a", "inside-low-b", "inside-high-a", "inside-high-b");
            assertThat(paths(table, filter(table, scope(table, List.of(term(LOWER, PartitionPredicateOperator.GREATER_THAN))))))
                    .containsExactlyInAnyOrder("inside-high-a", "inside-high-b", "outside-after");
            assertThat(paths(table, filter(table, scope(table, List.of(term(UPPER, PartitionPredicateOperator.LESS_THAN))))))
                    .containsExactlyInAnyOrder("outside-before", "inside-low-a", "inside-low-b");
            assertThat(paths(table, filter(table, scope(table, List.of(term(AFTER, PartitionPredicateOperator.GREATER_THAN))))))
                    .isEmpty();
            var nullToken = scope(table, List.of(new PartitionTerm(TIME, PartitionLiteralKind.NULL, "")));
            assertThat(nullToken).startsWith("p1:");
            assertThat(paths(table, filter(table, nullToken))).containsExactly("outside-null");
            assertThat(IcebergReclusterScope.current(REVISION, rangeToken)).isTrue();
            assertThat(IcebergReclusterScope.current("changed", rangeToken)).isFalse();
            assertThatThrownBy(() -> IcebergReclusterScope.filter(table, "changed", rangeToken))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> filter(table, "p1:" + rangeToken.substring(3)))
                    .isInstanceOf(RuntimeException.class);
            for (String old : List.of("p2:", "p3:", "p4:")) {
                assertThatThrownBy(() -> filter(table, old + rangeToken.substring(3)))
                        .isInstanceOf(IllegalArgumentException.class);
            }

            var equality = scope(table, List.of(term(LOWER, PartitionPredicateOperator.EQUAL)));
            assertThat(equality).startsWith("p5:");
            assertThat(paths(table, filter(table, equality))).containsExactlyInAnyOrder("inside-low-a", "inside-low-b");
            var outside = physicalPaths(table, org.apache.iceberg.expressions.Expressions.alwaysTrue()).stream()
                    .filter(path -> !path.contains("/inside-low-")).toList();
            table.replaceSortOrder().asc("payload", NullOrder.NULLS_LAST).commit();
            table.refresh();
            var attempt = UUID.randomUUID();
            var selected = filter(table, equality);
            var staged = IcebergCompactionExecutor.stageRecluster(table, table.sortOrder(), attempt,
                    rows -> IcebergCompactionExecutor.sortBySortOrder(rows, table.sortOrder(), table.schema()),
                    () -> { }, selected);
            assertThat(staged).hasSize(1);
            assertThat(IcebergCompactionExecutor.publishRecluster(table, table.sortOrder(), UUID.randomUUID(),
                    "timestamp-identity", attempt, staged, selected)).isTrue();
            table.refresh();
            var currentPaths = physicalPaths(table, org.apache.iceberg.expressions.Expressions.alwaysTrue());
            assertThat(currentPaths).containsAll(outside).noneMatch(path -> path.contains("/inside-low-")).hasSize(6);
            long published = table.currentSnapshot().snapshotId();
            assertThat(readRows(table, published)).containsExactlyInAnyOrderElementsOf(readRows(table, initial));
            assertThat(readRows(table, published)).contains(List.of(LocalDateTime.parse(LOWER), "inside-low-a"));
            var empty = filter(table, scope(table, List.of(term(AFTER, PartitionPredicateOperator.GREATER_THAN))));
            var emptyAttempt = UUID.randomUUID();
            var noFiles = IcebergCompactionExecutor.stageRecluster(table, table.sortOrder(), emptyAttempt,
                    rows -> { }, () -> { }, empty);
            assertThat(noFiles).isEmpty();
            assertThat(IcebergCompactionExecutor.publishRecluster(table, table.sortOrder(), UUID.randomUUID(),
                    "timestamp-identity", emptyAttempt, noFiles, empty)).isFalse();
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(published);
        } finally {
            TimeZone.setDefault(originalZone);
            if (catalog instanceof AutoCloseable closeable) closeable.close();
        }
    }

    @Test
    void rejectsUnqualifiedPrecisionTimezoneAndSelectedHistoricalSpec() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var catalog = open();
        try {
            var table = create(catalog, "identity", SCHEMA, PartitionSpec.builderFor(SCHEMA).identity(TIME).build());
            assertThatThrownBy(() -> scope(table, List.of(term("2024-01-01T00:00:00.000000001", PartitionPredicateOperator.EQUAL))))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> scope(table, List.of(term("2024-01-01T00:00:00+00:00", PartitionPredicateOperator.EQUAL))))
                    .isInstanceOf(java.time.format.DateTimeParseException.class);
            for (var unsupported : List.<org.apache.iceberg.types.Type>of(Types.TimestampType.withZone(),
                    Types.TimestampNanoType.withoutZone())) {
                var schema = new Schema(Types.NestedField.optional(1, TIME, unsupported));
                var unqualified = catalog.createTable(TableIdentifier.of("db",
                        unsupported.typeId().name().toLowerCase(java.util.Locale.ROOT)), schema,
                        PartitionSpec.builderFor(schema).identity(TIME).build(), Map.of("format-version", "3"));
                assertThatThrownBy(() -> scope(unqualified, List.of(term(LOWER, PartitionPredicateOperator.EQUAL))))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            var evolved = create(catalog, "evolved", SCHEMA, PartitionSpec.builderFor(SCHEMA).month(TIME).build());
            append(evolved, "2024-02-01T00:00:00", "historical");
            evolved.updateSpec().removeField(evolved.spec().fields().get(0).name()).addField(TIME).commit();
            evolved.refresh();
            var bound = scope(evolved, List.of(term("2024-02-01T00:00:00", PartitionPredicateOperator.EQUAL)));
            assertThat(bound).startsWith("p5:");
            assertThatThrownBy(() -> IcebergCompactionExecutor.stageRecluster(evolved, evolved.sortOrder(),
                    UUID.randomUUID(), rows -> { }, () -> { }, filter(evolved, bound)))
                    .isInstanceOfAny(IllegalArgumentException.class, UnsupportedOperationException.class);
        } finally {
            if (catalog instanceof AutoCloseable closeable) closeable.close();
        }
    }

    @Test
    void timestampIdentityComposesWithExistingIdentityTermsButNotTransformedScopes() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var catalog = open();
        try {
            var composite = create(catalog, "composite", SCHEMA,
                    PartitionSpec.builderFor(SCHEMA).identity(TIME).identity("payload").build());
            append(composite, LOWER, "selected");
            append(composite, UPPER, "outside-other");
            append(composite, LOWER, "outside-payload");
            var exact = scope(composite, List.of(term(LOWER, PartitionPredicateOperator.GREATER_THAN_OR_EQUAL),
                    new PartitionTerm("payload", PartitionLiteralKind.STRING, "selected", PartitionPredicateOperator.EQUAL)));
            assertThat(exact).startsWith("p5:");
            assertThat(paths(composite, filter(composite, exact))).containsExactly("selected");

            var mixedSchema = new Schema(Types.NestedField.optional(1, TIME, Types.TimestampType.withoutZone()),
                    Types.NestedField.optional(2, "day", Types.DateType.get()));
            var mixed = create(catalog, "mixed", mixedSchema,
                    PartitionSpec.builderFor(mixedSchema).identity(TIME).month("day").build());
            assertThatThrownBy(() -> scope(mixed, List.of(term(LOWER, PartitionPredicateOperator.EQUAL),
                    new PartitionTerm("day", PartitionLiteralKind.DATE, "2024-02-01", PartitionPredicateOperator.GREATER_THAN_OR_EQUAL),
                    new PartitionTerm("day", PartitionLiteralKind.DATE, "2024-03-01", PartitionPredicateOperator.LESS_THAN))))
                    .isInstanceOf(IllegalArgumentException.class);
        } finally {
            if (catalog instanceof AutoCloseable closeable) closeable.close();
        }
    }

    @Test
    void legacyCanonicalWireBytesRemainExact() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var catalog = open();
        try {
            var identity = create(catalog, "identity", SCHEMA, PartitionSpec.builderFor(SCHEMA).identity(TIME).build());
            assertRevision(identity, List.of(new PartitionTerm(TIME, PartitionLiteralKind.NULL, "")),
                    "p1:AAhyZXZpc2lvbgAAAAEAAAABAARudWxs");
            assertRevision(identity, List.of(term(LOWER, PartitionPredicateOperator.EQUAL)),
                    "p5:AAhyZXZpc2lvbgAAAAEAAAABAAVFUVVBTAAcIjE5NjktMTItMzFUMjM6NTk6NTkuOTk5OTk5Ig");
            var longSchema = new Schema(Types.NestedField.optional(1, "p", Types.LongType.get()));
            var integer = create(catalog, "integer", longSchema, PartitionSpec.builderFor(longSchema).identity("p").build());
            assertRevision(integer, List.of(new PartitionTerm("p", PartitionLiteralKind.INTEGER, "5", PartitionPredicateOperator.EQUAL)),
                    "p1:AAhyZXZpc2lvbgAAAAEAAAABAAE1");
            assertRevision(integer, List.of(
                    new PartitionTerm("p", PartitionLiteralKind.INTEGER, "0", PartitionPredicateOperator.GREATER_THAN_OR_EQUAL),
                    new PartitionTerm("p", PartitionLiteralKind.INTEGER, "10", PartitionPredicateOperator.LESS_THAN)),
                    "p2:AAhyZXZpc2lvbgAAAAIAAAABABVHUkVBVEVSX1RIQU5fT1JfRVFVQUwAATAAAAABAAlMRVNTX1RIQU4AAjEw");
            var dateSchema = new Schema(Types.NestedField.optional(1, "p", Types.DateType.get()));
            var date = create(catalog, "date", dateSchema, PartitionSpec.builderFor(dateSchema).month("p").build());
            assertRevision(date, List.of(
                    new PartitionTerm("p", PartitionLiteralKind.DATE, "2024-02-01", PartitionPredicateOperator.GREATER_THAN_OR_EQUAL),
                    new PartitionTerm("p", PartitionLiteralKind.DATE, "2024-03-01", PartitionPredicateOperator.LESS_THAN)),
                    "p3:AAhyZXZpc2lvbgAAAAIAAAABABVHUkVBVEVSX1RIQU5fT1JfRVFVQUwADCIyMDI0LTAyLTAxIgAAAAEACUxF"
                            + "U1NfVEhBTgAMIjIwMjQtMDMtMDEi");
            var timestamp = create(catalog, "timestamp", SCHEMA, PartitionSpec.builderFor(SCHEMA).month(TIME).build());
            assertRevision(timestamp, List.of(term("2024-02-01T00:00:00", PartitionPredicateOperator.GREATER_THAN_OR_EQUAL),
                    term("2024-03-01T00:00:00", PartitionPredicateOperator.LESS_THAN)),
                    "p4:AAhyZXZpc2lvbgAAAAIAAAABABVHUkVBVEVSX1RIQU5fT1JfRVFVQUwAFSIyMDI0LTAyLTAxVDAwOjAwOjAwIgAAAAEACUxF"
                            + "U1NfVEhBTgAVIjIwMjQtMDMtMDFUMDA6MDA6MDAi");
        } finally {
            if (catalog instanceof AutoCloseable closeable) closeable.close();
        }
    }

    private static void assertRevision(Table table, List<PartitionTerm> terms, String expected) {
        assertThat(scope(table, terms)).isEqualTo(expected);
        assertThat(filter(table, expected)).isNotNull();
    }

    private Catalog open() {
        var catalog = CatalogUtil.buildIcebergCatalog("identity-timestamp",
                Map.of("type", "hadoop", "warehouse", warehouse.toString()),
                new org.apache.hadoop.conf.Configuration());
        ((SupportsNamespaces) catalog).createNamespace(Namespace.of("db"));
        return catalog;
    }

    private static Table create(Catalog catalog, String name, Schema schema, PartitionSpec spec) {
        return catalog.createTable(TableIdentifier.of("db", name), schema, spec, Map.of("format-version", "2"));
    }

    private static String scope(Table table, List<PartitionTerm> terms) {
        return IcebergReclusterScope.bind(table, REVISION, terms);
    }

    private static Expression filter(Table table, String token) {
        return IcebergReclusterScope.filter(table, REVISION, token);
    }

    private static PartitionTerm term(String text, PartitionPredicateOperator operator) {
        return new PartitionTerm(TIME, PartitionLiteralKind.TIMESTAMP, text, operator);
    }

    private static void append(Table table, String text, String payload) throws IOException {
        LocalDateTime date = text == null ? null : LocalDateTime.parse(text);
        var partition = new PartitionData(table.spec().partitionType());
        Long micros = date == null ? null : DateTimeUtil.microsFromTimestamp(date);
        Object partitionValue = micros;
        if (micros != null && !table.spec().fields().get(0).transform().isIdentity()) {
            partitionValue = Transforms.<Long>month().bind(Types.TimestampType.withoutZone()).apply(micros);
        }
        partition.set(0, partitionValue);
        if (table.spec().fields().size() == 2) partition.set(1, payload); // composite identity fixture
        var row = GenericRecord.create(table.schema());
        row.setField(TIME, date);
        row.setField("payload", payload);
        var output = table.io().newOutputFile(table.location() + "/data/" + payload + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).withPartition(partition).build();
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static List<String> paths(Table table, Expression scope) throws IOException {
        return physicalPaths(table, scope).stream()
                .map(path -> path.substring(path.lastIndexOf('/') + 1, path.length() - ".parquet".length())).toList();
    }

    private static List<String> physicalPaths(Table table, Expression scope) throws IOException {
        var paths = new ArrayList<String>();
        try (var tasks = table.newScan().filter(scope).planFiles()) {
            for (var task : tasks) {
                assertThat(task.residual().op()).isEqualTo(Expression.Operation.TRUE);
                paths.add(task.file().path().toString());
            }
        }
        return paths;
    }

    private static List<List<Object>> readRows(Table table, long snapshot) throws IOException {
        var rows = new ArrayList<List<Object>>();
        try (var tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var task : tasks) {
                try (var reader = Parquet.read(table.io().newInputFile(task.file().path().toString()))
                        .project(table.schema()).createReaderFunc(file -> GenericParquetReaders.buildReader(
                                table.schema(), file)).<Record>build()) {
                    for (var row : reader) {
                        rows.add(java.util.Arrays.asList(row.getField(TIME), row.getField("payload").toString()));
                    }
                }
            }
        }
        return rows;
    }
}

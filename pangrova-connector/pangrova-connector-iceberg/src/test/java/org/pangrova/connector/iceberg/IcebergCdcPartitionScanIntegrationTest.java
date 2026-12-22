package org.pangrova.connector.iceberg;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.connector.api.enums.CdcRowKind;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.write.IcebergPageSinkProvider;
import org.pangrova.types.value.TypedRow;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary CDC mutation uses the selected snapshot metadata, not all unrelated physical partitions. */
class IcebergCdcPartitionScanIntegrationTest {
    private static final TableIdentifier TABLE = TableIdentifier.of("raw", "events");
    private static final int UNRELATED_ROWS = 100_001;
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public String getUser() { return "test"; }
        @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
        @Override public Optional<String> getSchema() { return Optional.of("raw"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "test-tenant"); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
    };

    @Test
    void completeImagesSelectExactCompositeAndNullIdentityPartitions(@TempDir Path directory) throws Exception {
        var hadoop = new Configuration();
        hadoop.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        hadoop.setBoolean("fs.file.impl.disable.cache", true);
        try (var catalog = new HadoopCatalog(hadoop, directory.toUri().toString())) {
            catalog.createNamespace(Namespace.of("raw"));
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.optional(2, "region", Types.StringType.get()),
                    Types.NestedField.optional(3, "group_id", Types.IntegerType.get()),
                    Types.NestedField.required(4, "value", Types.IntegerType.get()));
            var spec = PartitionSpec.builderFor(schema).identity("region").identity("group_id").build();
            var table = catalog.createTable(TABLE, schema, spec, Map.of("format-version", "2"));
            append(table, "x", 1, 1, 2);
            append(table, null, null, 3, 1);
            // This tuple is not an input/change partition, although each component
            // occurs independently in the selected tuple set.
            append(table, "x", 2, 1000, UNRELATED_ROWS);
            table.refresh();
            long before = table.currentSnapshot().snapshotId();
            var metadata = new IcebergMetadata(catalog, "lake");
            var handle = metadata.getTableHandle(SESSION, new SchemaTableName("raw", "events"));
            var output = metadata.beginCdcMerge(SESSION, handle);
            byte[] fragment;
            try (var sink = new IcebergPageSinkProvider(catalog).createCdcPageSink(
                    ConnectorTransactionHandle.empty(), SESSION, output)) {
                sink.appendRow(row(1, "x", 1, 1), CdcRowKind.UPDATE_BEFORE);
                sink.appendRow(row(1, "q", 2, 9), CdcRowKind.UPDATE_AFTER);
                sink.appendRow(row(2, "x", 1, 2), CdcRowKind.DELETE);
                sink.appendRow(row(3, null, null, 3), CdcRowKind.DELETE);
                fragment = sink.finishWithMetadata();
            }
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(before);
            publishStaged(table, fragment);
            try (var independent = new HadoopCatalog(hadoop, directory.toUri().toString())) {
                var current = independent.loadTable(TABLE);
                long selected = current.currentSnapshot().snapshotId();
                assertThat(selected).isNotEqualTo(before);
                assertThat(affected(current, before)).containsExactlyInAnyOrder("1:x:1:1", "2:x:1:2", "3:null:null:3");
                assertThat(affected(current, selected)).containsExactly("1:q:2:9");
                assertUnrelated(current, before, UNRELATED_ROWS);
                assertUnrelated(current, selected, UNRELATED_ROWS);
            }
        }
    }

    @Test
    void moveAndAppendDoNotRequireReadingExistingDestinationRows(@TempDir Path directory) throws Exception {
        var hadoop = new Configuration();
        hadoop.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        hadoop.setBoolean("fs.file.impl.disable.cache", true);
        try (var catalog = new HadoopCatalog(hadoop, directory.toUri().toString())) {
            catalog.createNamespace(Namespace.of("raw"));
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.optional(2, "region", Types.StringType.get()),
                    Types.NestedField.optional(3, "group_id", Types.IntegerType.get()),
                    Types.NestedField.required(4, "value", Types.IntegerType.get()));
            var spec = PartitionSpec.builderFor(schema).identity("region").identity("group_id").build();
            var table = catalog.createTable(TABLE, schema, spec,
                    Map.of("format-version", "2", TableProperties.DEFAULT_WRITE_METRICS_MODE, "none"));
            append(table, "x", 1, 1, 3);
            append(table, "x", 2, 1000, UNRELATED_ROWS);
            table.refresh();
            long before = table.currentSnapshot().snapshotId();
            var metadata = new IcebergMetadata(catalog, "lake");
            var handle = metadata.getTableHandle(SESSION, new SchemaTableName("raw", "events"));
            var output = metadata.beginCdcMerge(SESSION, handle);
            byte[] fragment;
            try (var sink = new IcebergPageSinkProvider(catalog).createCdcPageSink(
                    ConnectorTransactionHandle.empty(), SESSION, output)) {
                sink.appendRow(row(2, "x", 1, 2), CdcRowKind.UPDATE_BEFORE);
                sink.appendRow(row(2, "x", 2, 9), CdcRowKind.UPDATE_AFTER);
                sink.appendRow(row(3, "x", 1, 3), CdcRowKind.DELETE);
                sink.appendRow(row(4, "x", 2, 4), CdcRowKind.INSERT);
                sink.appendRow(row(4, "x", 2, 4), CdcRowKind.INSERT);
                sink.appendRow(row(5, "x", 1, 5), CdcRowKind.INSERT);
                sink.appendRow(row(5, "x", 1, 5), CdcRowKind.DELETE);
                fragment = sink.finishWithMetadata();
            }
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(before);
            publishStaged(table, fragment);
            try (var independent = new HadoopCatalog(hadoop, directory.toUri().toString())) {
                var current = independent.loadTable(TABLE);
                long selected = current.currentSnapshot().snapshotId();
                assertThat(selected).isNotEqualTo(before);
                assertThat(affected(current, before)).containsExactlyInAnyOrder("1:x:1:1", "2:x:1:2", "3:x:1:3");
                assertThat(affected(current, selected))
                        .containsExactlyInAnyOrder("1:x:1:1", "2:x:2:9", "4:x:2:4", "4:x:2:4");
                assertUnrelated(current, before, UNRELATED_ROWS);
                assertUnrelated(current, selected, UNRELATED_ROWS);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"full", "none"})
    void completeRowsUseWholeFileMetricsWithoutChangingOriginalRowPositions(String metricsMode,
            @TempDir Path directory) throws Exception {
        var hadoop = new Configuration();
        hadoop.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        hadoop.setBoolean("fs.file.impl.disable.cache", true);
        try (var catalog = new HadoopCatalog(hadoop, directory.toUri().toString())) {
            catalog.createNamespace(Namespace.of("raw"));
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.optional(2, "region", Types.StringType.get()),
                    Types.NestedField.optional(3, "group_id", Types.IntegerType.get()),
                    Types.NestedField.required(4, "value", Types.IntegerType.get()));
            var table = catalog.createTable(TABLE, schema, PartitionSpec.unpartitioned(),
                    Map.of("format-version", "2", TableProperties.DEFAULT_WRITE_METRICS_MODE, metricsMode));
            append(table, "x", 1, 1, 3);
            // Full metrics can exclude the large unrelated file. Without metrics the
            // SDK retains it conservatively within the original scan budget.
            int unrelatedRows = "full".equals(metricsMode) ? UNRELATED_ROWS : 100;
            append(table, "x", 1, 1000, unrelatedRows);
            table.refresh();
            long before = table.currentSnapshot().snapshotId();
            var metadata = new IcebergMetadata(catalog, "lake");
            var output = metadata.beginCdcMerge(SESSION,
                    metadata.getTableHandle(SESSION, new SchemaTableName("raw", "events")));
            byte[] fragment;
            try (var sink = new IcebergPageSinkProvider(catalog).createCdcPageSink(
                    ConnectorTransactionHandle.empty(), SESSION, output)) {
                // Keep original position zero. Moving to residual row ordinals would
                // incorrectly remove row one instead of the two actual positions.
                sink.appendRow(row(2, "x", 1, 2), CdcRowKind.UPDATE_BEFORE);
                sink.appendRow(row(2, "x", 1, 9), CdcRowKind.UPDATE_AFTER);
                sink.appendRow(row(3, "x", 1, 3), CdcRowKind.DELETE);
                fragment = sink.finishWithMetadata();
            }
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(before);
            publishStaged(table, fragment);
            try (var independent = new HadoopCatalog(hadoop, directory.toUri().toString())) {
                var current = independent.loadTable(TABLE);
                long selected = current.currentSnapshot().snapshotId();
                assertThat(selected).isNotEqualTo(before);
                assertThat(affected(current, before)).containsExactlyInAnyOrder("1:x:1:1", "2:x:1:2", "3:x:1:3");
                assertThat(affected(current, selected)).containsExactlyInAnyOrder("1:x:1:1", "2:x:1:9");
                assertUnrelated(current, before, unrelatedRows);
                assertUnrelated(current, selected, unrelatedRows);
            }
        }
    }

    private static void publishStaged(Table table, byte[] fragment) throws Exception {
        // Independent SDK publishes staged data/delete files only in this component
        // oracle. The Coordinator's durable CDC commit is tested separately.
        var staged = new ObjectMapper().readTree(fragment);
        assertThat(staged.get("operation").asText()).isEqualTo("CDC_MERGE");
        var delta = table.newRowDelta();
        for (var file : staged.get("dataFiles")) {
            delta.addRows((DataFile) ContentFileParser.fromJson(file, table.specs()));
        }
        for (var file : staged.get("deleteFiles")) {
            delta.addDeletes((DeleteFile) ContentFileParser.fromJson(file, table.specs()));
        }
        delta.commit();
    }

    private static TypedRow row(long id, String region, Integer group, int value) {
        return TypedRow.builder().putRaw("id", id).putRaw("region", region)
                .putRaw("group_id", group).putRaw("value", value).build();
    }

    private static void append(Table table, String region, Integer group, long start, int count) throws Exception {
        var outputs = OutputFileFactory.builderFor(table, 0, 0L).format(FileFormat.PARQUET).build();
        var partition = new PartitionData(table.spec().partitionType());
        if (table.spec().isPartitioned()) {
            partition.set(0, region);
            partition.set(1, group);
        }
        var output = table.spec().isPartitioned() ? outputs.newOutputFile(partition) : outputs.newOutputFile();
        var builder = Parquet.writeData(output).schema(table.schema()).withSpec(table.spec())
                .metricsConfig(MetricsConfig.forTable(table)).createWriterFunc(GenericParquetWriter::create);
        if (table.spec().isPartitioned()) {
            builder.withPartition(partition);
        }
        var writer = builder.<Record>build();
        try (writer) {
            for (int index = 0; index < count; index++) {
                long id = start + index;
                var record = GenericRecord.create(table.schema());
                record.setField("id", id);
                record.setField("region", region);
                record.setField("group_id", group);
                record.setField("value", Math.toIntExact(id));
                writer.write(record);
            }
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static List<String> affected(Table table, long snapshot) throws Exception {
        var values = new ArrayList<String>();
        try (var reader = IcebergGenerics.read(table).useSnapshot(snapshot)
                .where(Expressions.lessThan("id", 1000L)).build()) {
            for (var row : reader) {
                values.add(row.getField("id") + ":" + row.getField("region") + ":"
                        + row.getField("group_id") + ":" + row.getField("value"));
            }
        }
        return List.copyOf(values);
    }

    private static void assertUnrelated(Table table, long snapshot, int expectedRows) throws Exception {
        int count = 0;
        try (var reader = IcebergGenerics.read(table).useSnapshot(snapshot)
                .where(Expressions.greaterThanOrEqual("id", 1000L)).build()) {
            for (var row : reader) {
                long expected = 1000L + count++;
                assertThat(row.getField("id")).isEqualTo(expected);
                assertThat(row.getField("value")).isEqualTo(Math.toIntExact(expected));
            }
        }
        assertThat(count).isEqualTo(expectedRows);
    }
}

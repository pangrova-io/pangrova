package org.pangrova.connector.iceberg;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.handle.IcebergSplit;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergAppendSequenceTest {
    @TempDir Path warehouse;

    private static final Schema TEST_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }

        @Override public String getUser() { return "test"; }
        @Override public Optional<String> getCatalog() { return Optional.of("test_catalog"); }
        @Override public Optional<String> getSchema() { return Optional.empty(); }
        @Override public Map<String, String> getProperties() { return Map.of(); }
    };

    @Test
    void incrementalReadKeepsRealAddedRowsWithPreservedDataSequence() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new org.apache.iceberg.hadoop.HadoopCatalog(
                new org.apache.hadoop.conf.Configuration(), warehouse.toUri().toString())) {
            catalog.createNamespace(org.apache.iceberg.catalog.Namespace.of("db"));
            exercise(catalog);
        }
    }

    private static void exercise(org.apache.iceberg.catalog.Catalog catalog) throws Exception {
        Table table = catalog.createTable(TableIdentifier.of("db", "preserved_sequence"), TEST_SCHEMA,
                PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
        DataFile original = sequenceRow(table, 1);
        table.newAppend().appendFile(original).commit();
        long from = table.currentSnapshot().snapshotId();
        long sequence = table.currentSnapshot().sequenceNumber();
        DataFile imported = sequenceRow(table, 2);
        var manifestWriter = org.apache.iceberg.ManifestFiles.write(2, table.spec(),
                table.io().newOutputFile(table.location() + "/metadata/imported.avro"), null);
        try (manifestWriter) {
            manifestWriter.add(imported, sequence);
        }
        table.newFastAppend().appendManifest(manifestWriter.toManifestFile()).commit();
        long to = table.currentSnapshot().snapshotId();
        try (var files = table.newIncrementalAppendScan().fromSnapshotExclusive(from).toSnapshot(to).planFiles()) {
            assertThat(files).singleElement().satisfies(task -> {
                assertThat(task.file().path().toString()).isEqualTo(imported.path().toString());
                assertThat(task.file().dataSequenceNumber()).isEqualTo(sequence);
            });
        }
        var splits = splits(catalog, table, "preserved_sequence", from, to);
        assertThat(splits).singleElement().isInstanceOfSatisfying(IcebergSplit.class, split -> {
            assertThat(split.filePath()).isEqualTo(imported.path().toString());
            assertThat(split.filePath()).isNotEqualTo(original.path().toString());
        });
        try (var rows = org.apache.iceberg.parquet.Parquet.read(table.io().newInputFile(
                ((IcebergSplit) splits.get(0)).filePath())).project(table.schema())
                .createReaderFunc(schema -> org.apache.iceberg.data.parquet.GenericParquetReaders.buildReader(
                        table.schema(), schema)).build()) {
            assertThat(rows).singleElement().satisfies(row ->
                    assertThat(((org.apache.iceberg.data.Record) row).getField("id")).isEqualTo(2L));
        }
    }

    @Test
    void incrementalRangeUsesAddedMembershipAcrossRealManifestMerge() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new org.apache.iceberg.hadoop.HadoopCatalog(
                new org.apache.hadoop.conf.Configuration(), warehouse.toUri().toString())) {
            catalog.createNamespace(org.apache.iceberg.catalog.Namespace.of("db"));
            Table table = catalog.createTable(TableIdentifier.of("db", "merged_manifest"), TEST_SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of(TableProperties.FORMAT_VERSION, "2",
                            TableProperties.MANIFEST_MERGE_ENABLED, "true",
                            TableProperties.MANIFEST_MIN_MERGE_COUNT, "1"));
            var original = sequenceRow(table, 1);
            var added = sequenceRow(table, 2);
            table.newAppend().appendFile(original).commit();
            long from = table.currentSnapshot().snapshotId();
            table.newAppend().appendFile(added).commit();
            long to = table.currentSnapshot().snapshotId();
            assertThat(table.currentSnapshot().dataManifests(table.io()))
                    .anySatisfy(manifest -> {
                        assertThat(manifest.hasAddedFiles()).isTrue();
                        assertThat(manifest.hasExistingFiles()).isTrue();
                    });
            var later = sequenceRow(table, 3);
            table.newAppend().appendFile(later).commit();
            assertThat(splits(catalog, table, "merged_manifest", from, to))
                    .singleElement().isInstanceOfSatisfying(IcebergSplit.class, split ->
                            assertThat(split.filePath()).isEqualTo(added.path().toString()));
            table.newOverwrite().deleteFile(added).commit();
            long overwritten = table.currentSnapshot().snapshotId();
            assertThatThrownBy(() -> splits(catalog, table, "merged_manifest", from, overwritten))
                    .hasMessageContaining("append-only snapshot range");
        }
    }

    @Test
    void incrementalRangeRejectsExpiredIntermediateHistory() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new org.apache.iceberg.hadoop.HadoopCatalog(
                new org.apache.hadoop.conf.Configuration(), warehouse.toUri().toString())) {
            catalog.createNamespace(org.apache.iceberg.catalog.Namespace.of("db"));
            Table table = catalog.createTable(TableIdentifier.of("db", "expired_history"), TEST_SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of(TableProperties.FORMAT_VERSION, "2"));
            var original = sequenceRow(table, 1);
            table.newAppend().appendFile(original).commit();
            long from = table.currentSnapshot().snapshotId();
            var intermediate = sequenceRow(table, 2);
            table.newAppend().appendFile(intermediate).commit();
            long middle = table.currentSnapshot().snapshotId();
            var target = sequenceRow(table, 3);
            table.newAppend().appendFile(target).commit();
            long to = table.currentSnapshot().snapshotId();
            table.expireSnapshots().expireSnapshotId(middle).cleanExpiredFiles(false).commit();
            table.refresh();
            assertThat(table.snapshot(middle)).isNull();
            assertThat(table.snapshot(from)).isNotNull();
            assertThat(table.snapshot(to)).isNotNull();
            assertThat(table.io().newInputFile(intermediate.path().toString()).exists()).isTrue();
            assertThatThrownBy(() -> splits(catalog, table, "expired_history", from, to))
                    .hasMessageContaining("retained ancestor");
        }
    }

    private static List<ConnectorSplit> splits(org.apache.iceberg.catalog.Catalog catalog,
            Table table, String name, long from, long to) {
        var manager = new IcebergSplitManager("test_catalog", catalog, new IcebergExpressionToSubstrait());
        var handle = IcebergTableHandleFactory.fromTable("db", name, table).withIncrementalRead(from, to);
        var source = manager.getSplits(ConnectorTransactionHandle.empty(), SESSION, handle,
                DynamicFilter.ALL, Constraint.EMPTY);
        try {
            return source.getNextBatch(1000);
        } finally {
            source.close();
        }
    }

    private static DataFile sequenceRow(Table table, long id) throws java.io.IOException {
        var row = org.apache.iceberg.data.GenericRecord.create(table.schema());
        row.setField("id", id);
        row.setField("name", "row-" + id);
        var writer = org.apache.iceberg.parquet.Parquet.writeData(table.io().newOutputFile(
                table.location() + "/data/" + id + ".parquet")).schema(table.schema())
                .createWriterFunc(org.apache.iceberg.data.parquet.GenericParquetWriter::create)
                .withSpec(table.spec()).build();
        try (writer) {
            writer.write(row);
        }
        return writer.toDataFile();
    }

}

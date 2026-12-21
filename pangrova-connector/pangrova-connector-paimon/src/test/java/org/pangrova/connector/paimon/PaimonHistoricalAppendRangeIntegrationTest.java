package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.SnapshotRange;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.handle.PaimonSplit;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.v2.PaimonReadMode;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Real SDK append interval, historical declaration and the exact Native-facing physical descriptors. */
class PaimonHistoricalAppendRangeIntegrationTest {
    private static final Identifier TABLE = Identifier.create("db", "history");
    private static final SchemaTableName NAME = new SchemaTableName("db", "history");

    @TempDir java.nio.file.Path directory;

    @Test
    void earlierAppendIntervalSurvivesLaterMultimodalSchemaEvolution() throws Exception {
        var warehouse = new Path(directory.resolve("warehouse").toString());
        verify(directory, () -> new FileSystemCatalog(new LocalFileIO(), warehouse));
    }

    static void verify(java.nio.file.Path directory, Supplier<Catalog> catalogs) throws Exception {
        long base;
        long target;
        List<String> original;
        try (var catalog = catalogs.get()) {
            catalog.createDatabase("db", true);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("row-tracking.enabled", "true").option("data-evolution.enabled", "true")
                    .option("manifest.merge-min-count", "1000").build(), false);
            append(reload(catalog), directory, 10);
            base = reload(catalog).snapshotManager().latestSnapshot().id();
            append(reload(catalog), directory, 20);
            append(reload(catalog), directory, 30);
            var table = reload(catalog);
            target = table.snapshotManager().latestSnapshot().id();
            original = officialFiles(table, base, target);
            assertThat(original).hasSize(2);
            append(reload(catalog), directory, 40);
            catalog.alterTable(TABLE, List.of(
                    SchemaChange.addColumn("picture", DataTypes.BYTES(), "__BLOB_FIELD", null),
                    SchemaChange.addColumn("descriptor", DataTypes.BYTES(), "__BLOB_DESCRIPTOR_FIELD", null),
                    SchemaChange.addColumn("view", DataTypes.BYTES(), "__BLOB_VIEW_FIELD", null),
                    SchemaChange.addColumn("embedding", DataTypes.ARRAY(DataTypes.FLOAT()),
                            "__VECTOR_FIELD;3; embedding", null)), false);
        }
        try (var catalog = catalogs.get(); var registry = new PaimonSplitRegistry()) {
            var current = reload(catalog);
            assertThat(current.snapshotManager().latestSnapshot().id()).isGreaterThan(target);
            assertThat(current.options()).containsKeys(CoreOptions.BLOB_FIELD.key(),
                    CoreOptions.BLOB_DESCRIPTOR_FIELD.key(), CoreOptions.BLOB_VIEW_FIELD.key(),
                    CoreOptions.VECTOR_FIELD.key());
            var metadata = new PaimonMetadata(catalog, "metadata", registry);
            var session = new ReadSession("append-interval");
            metadata.beginQuery(session);
            var selector = ((PaimonTableHandle) metadata.getTableHandle(session, NAME))
                    .withIncrementalRange(new SnapshotRange(base, target));
            var binding = metadata.bindRead(session, selector);
            assertThat(binding.snapshotId()).hasValue(target);
            assertThat(binding.declaration().metadata().columns()).containsExactly("id");
            var selected = (PaimonTableHandle) binding.handle();
            var view = PaimonSnapshotScanView.openIncremental(current, selected,
                    current.snapshotManager().snapshot(target), selected.incrementalRange().orElseThrow());
            assertThat(view.rowType().getFieldNames()).containsExactly("id");
            assertThat(view.options()).doesNotContainKeys(CoreOptions.BLOB_FIELD.key(),
                    CoreOptions.BLOB_DESCRIPTOR_FIELD.key(), CoreOptions.BLOB_VIEW_FIELD.key(),
                    CoreOptions.VECTOR_FIELD.key());
            assertThat(view.fileIO()).isSameAs(current.fileIO());
            var read = view.newReadBuilder();
            var rows = new ArrayList<Long>();
            try (var reader = read.newRead().createReader(read.newScan().plan()).toCloseableIterator()) {
                while (reader.hasNext()) rows.add(reader.next().getLong(0));
            }
            assertThat(rows).containsExactlyInAnyOrder(20L, 30L);
            var splits = new PaimonSplitManager(metadata.getCatalogName(), catalog, registry)
                    .getBoundSplits(null, session, metadata, binding, DynamicFilter.ALL,
                            Constraint.EMPTY, SplitPlanningBudget.standard())
                    .getNextBatch(16).stream().map(PaimonSplit.class::cast).toList();
            assertThat(splits).extracting(PaimonSplit::primaryFilePath).containsExactlyInAnyOrderElementsOf(original);
            assertThat(splits).allSatisfy(split -> {
                assertThat(split.rowCount()).isEqualTo(1);
                assertThat(split.snapshotId()).isEqualTo(target);
                assertThat(split.fromSnapshotId()).isEqualTo(base);
                assertThat(split.toSnapshotId()).isEqualTo(target);
                var wire = DataSplitProtoCodec.fileDetail(split.toDataSplit()).getPaimon();
                assertThat(wire.getSnapshotId()).isEqualTo(target);
                assertThat(wire.getFromSnapshotId()).isEqualTo(base);
                assertThat(wire.getToSnapshotId()).isEqualTo(target);
                assertThat(wire.getReadMode()).isEqualTo(PaimonReadMode.PAIMON_READ_MODE_INCREMENTAL);
            });
            metadata.validateReadBinding(session, binding);

            var fullSession = new ReadSession("full-snapshot");
            metadata.beginQuery(fullSession);
            var full = metadata.bindRead(fullSession, selector.withTimeTravelSnapshot(Long.toString(target)));
            var fullSplits = new PaimonSplitManager(metadata.getCatalogName(), catalog, registry)
                    .getBoundSplits(null, fullSession, metadata, full, DynamicFilter.ALL,
                            Constraint.EMPTY, SplitPlanningBudget.standard())
                    .getNextBatch(16).stream().map(PaimonSplit.class::cast).toList();
            assertThat(fullSplits).hasSize(3).allSatisfy(split -> {
                assertThat(split.snapshotId()).isEqualTo(target);
                assertThat(split.fromSnapshotId()).isZero();
                assertThat(split.toSnapshotId()).isZero();
                assertThat(split.readMode()).isEqualTo("APPEND");
            });
        }
    }

    private static List<String> officialFiles(FileStoreTable table, long base, long target) throws Exception {
        // Compute independently before the later schema-only evolution changes its field declarations.
        var view = table.copy(Map.of("scan.mode", "incremental",
                "incremental-between", base + "," + target, "incremental-between-scan-mode", "delta"));
        var builder = view.newReadBuilder();
        var plan = builder.newScan().plan();
        var expectedRows = new ArrayList<Long>();
        try (var rows = builder.newRead().createReader(plan).toCloseableIterator()) {
            while (rows.hasNext()) expectedRows.add(rows.next().getLong(0));
        }
        assertThat(expectedRows).containsExactlyInAnyOrder(20L, 30L);
        var files = new ArrayList<String>();
        for (var split : plan.splits()) {
            var data = (DataSplit) split;
            for (var file : data.dataFiles()) {
                files.add(table.store().pathFactory().createDataFilePathFactory(data.partition(), data.bucket())
                        .toPath(file).toString());
            }
        }
        return files;
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private static void append(FileStoreTable table, java.nio.file.Path directory, long value) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var disk = new IOManagerImpl(directory.resolve("spill").toString());
             var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.withIOManager(disk);
            writer.write(GenericRow.of(value));
            commit.commit(writer.prepareCommit());
        }
    }

    private static final class ReadSession implements ConnectorSession, ConnectorQueryAuthority {
        private final String queryId;

        ReadSession(String queryId) { this.queryId = queryId; }
        @Override public String queryId() { return queryId; }
        @Override public boolean isClosed() { return false; }
        @Override public void requireDrained() { throw new AssertionError("Read planning cannot claim cleanup"); }
        @Override public ConnectorQueryOperation enterOperation() { return () -> { }; }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("metadata"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of(); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(this); }
    }
}

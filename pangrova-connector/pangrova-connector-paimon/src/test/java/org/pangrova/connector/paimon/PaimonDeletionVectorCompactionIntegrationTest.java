package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.handle.PaimonSplit;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.connector.paimon.scan.PaimonDataFileExtractor;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.v2.PhysicalFileReference;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Official SDK snapshots and ordinary connector split planning across PK/DV maintenance. */
class PaimonDeletionVectorCompactionIntegrationTest {
    private static final Identifier TABLE = Identifier.create("db", "events");

    @TempDir Path directory;

    @Test
    void mergeOnReadKeepsTheSdkCohortAndActualDeletionVectorsAcrossCompactionAndHistory() throws Exception {
        var options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("value", DataTypes.STRING())
                    .primaryKey("id").option("bucket", "1").option("file.format", "parquet")
                    .option("deletion-vectors.enabled", "true").option("deletion-vectors.merge-on-read", "true")
                    .option("changelog-producer", "lookup").option("compaction.min.file-num", "2")
                    .option("target-file-size", "16 kb").build(), false);
            Map<Integer, String> initial = new HashMap<>();
            for (int index = 0; index < 1000; index++) {
                String value = "base-" + index + "-" + UUID.nameUUIDFromBytes((index + "x")
                        .getBytes(StandardCharsets.UTF_8));
                initial.put(index + 1, value);
            }
            write(reload(catalog), initial.entrySet().stream().sorted(Map.Entry.comparingByKey())
                    .map(entry -> GenericRow.of(entry.getKey(), BinaryString.fromString(entry.getValue())))
                    .toArray(GenericRow[]::new));
            var snapshot = reload(catalog).latestSnapshot().orElseThrow();
            verifyRead(catalog, snapshot, initial, false, 1, 0);

            // Official lookup compaction preserves the old large file with a real deletion vector
            // rather than rewriting all its data on each small update.
            write(reload(catalog), row(RowKind.UPDATE_AFTER, 1, "aa"));
            write(reload(catalog), row(RowKind.DELETE, 2, initial.get(2)), row(RowKind.UPDATE_AFTER, 3, "c"));
            var dvSnapshot = reload(catalog).latestSnapshot().orElseThrow();
            var withDv = new HashMap<>(initial);
            withDv.put(1, "aa");
            withDv.remove(2);
            withDv.put(3, "c");
            assertThat(dvSnapshot.indexManifest()).isNotNull();
            verifyRead(catalog, dvSnapshot, withDv, false, 2, 1);

            // Select ordinary merge-on-read visibility of added Level-0 data while ingestion
            // disables automatic compaction. The prior physical DV remains part of the cohort.
            catalog.alterTable(TABLE, List.of(SchemaChange.setOption("write-only", "true")), false);
            write(reload(catalog), row(RowKind.UPDATE_AFTER, 1, "new-aa"), row(RowKind.DELETE, 4, initial.get(4)));
            var mixed = reload(catalog).latestSnapshot().orElseThrow();
            var expected = new HashMap<>(withDv);
            expected.put(1, "new-aa");
            expected.remove(4);
            verifyRead(catalog, mixed, expected, true, 3, 1);

            var current = reload(catalog);
            var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "coordinator", 1,
                    PaimonReadBinder.version(current, mixed).token());
            try (var registry = new PaimonSplitRegistry()) {
                var metadata = new PaimonMetadata(catalog, "fixture", registry);
                var result = metadata.executeCompaction(null, Map.of("arg0", "db.events"), run).get(0);
                var compacted = reload(catalog).latestSnapshot().orElseThrow();
                assertThat(result.getString("compaction_observation")).isEqualTo("COMMITTED");
                assertThat(result.getLong("committed_snapshot_id")).isEqualTo(compacted.id());
                assertThat(result.getLong("files_compacted")).isEqualTo(3L);
                assertThat(result.getLong("files_produced")).isEqualTo(1L);
                assertThat(compacted.changelogManifestList()).isNotNull();
                assertThat(reload(catalog).coreOptions().writeOnly()).isTrue();
                verifyRead(catalog, compacted, expected, false, 1, 0);
                verifyRead(catalog, mixed, expected, true, 3, 1);
                verifyRead(catalog, dvSnapshot, withDv, false, 2, 1);
                verifyRead(catalog, snapshot, initial, false, 1, 0);
                var replay = metadata.executeCompaction(null, Map.of("arg0", "db.events"), run).get(0);
                assertThat(replay.getLong("committed_snapshot_id")).isEqualTo(compacted.id());
                assertThat(reload(catalog).latestSnapshot().orElseThrow().uuid()).isEqualTo(compacted.uuid());
            }
        }
    }

    @Test
    void fixedMowRetainsTheOfficialVisibleDataAndIndependentIndexManifestAcrossHistory() throws Exception {
        var options = new Options();
        options.setString("warehouse", directory.resolve("mow-warehouse").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("value", DataTypes.STRING()).primaryKey("id").option("bucket", "1")
                    .option("file.format", "parquet").option("deletion-vectors.enabled", "true")
                    .option("deletion-vectors.merge-on-read", "false").option("changelog-producer", "none")
                    .option(org.apache.paimon.CoreOptions.INDEX_FILE_IN_DATA_FILE_DIR.key(), "false")
                    .option("lookup-wait", "true").option("compaction.min.file-num", "2")
                    .option("target-file-size", "16 kb").build(), false);
            Map<Integer, String> initial = new HashMap<>();
            for (int index = 0; index < 1000; index++) {
                String value = "base-" + index + "-" + UUID.nameUUIDFromBytes((index + "mow")
                        .getBytes(StandardCharsets.UTF_8));
                initial.put(index + 1, value);
            }
            write(reload(catalog), initial.entrySet().stream().sorted(Map.Entry.comparingByKey())
                    .map(entry -> GenericRow.of(entry.getKey(), BinaryString.fromString(entry.getValue())))
                    .toArray(GenericRow[]::new));
            var original = reload(catalog).latestSnapshot().orElseThrow();
            verifyMowClosure(catalog, original, initial, false);
            write(reload(catalog), row(RowKind.UPDATE_AFTER, 1, "aa"));
            write(reload(catalog), row(RowKind.DELETE, 2, initial.get(2)), row(RowKind.UPDATE_AFTER, 3, "c"));
            var selected = reload(catalog).latestSnapshot().orElseThrow();
            var updated = new HashMap<>(initial);
            updated.put(1, "aa");
            updated.remove(2);
            updated.put(3, "c");
            assertThat(selected.indexManifest()).isNotNull();
            verifyMowClosure(catalog, selected, updated, true);
            verifyMowClosure(catalog, original, initial, false);
            verifyMowMaintenance(catalog, selected, updated);
            verifyMowClosure(catalog, selected, updated, true);
            verifyMowClosure(catalog, original, initial, false);
        }
    }

    private void verifyMowMaintenance(Catalog catalog, Snapshot parent, Map<Integer, String> expected)
            throws Exception {
        var table = reload(catalog);
        var original = PaimonManifestClosure.inspectFixedMowSelection(table, parent, table.fileIO(),
                PaimonManifestClosure.Budget.maximum(), () -> {});
        var budget = new PaimonCompactionGroupBudget(64, 16L * 1024 * 1024, 64, 16L * 1024 * 1024);
        var group = PaimonMowCompactionEffects.group(table, parent, original, 0,
                budget.maxInputObjects(), budget.maxInputBytes(), () -> {});
        assertThat(group.index()).isNotNull();
        assertThat(group.inputs()).hasSize(group.files().size() + 1);
        String user = "fixed-mow-compact-" + UUID.randomUUID();
        PaimonAppendCompactionStage.Result result;
        try (var stage = PaimonAppendCompactionStage.fixedMow(table, parent, original, 0,
                user, directory.resolve("mow-stage-spill"), budget, 64 * 1024, () -> {})) {
            result = stage.execute(() -> {});
        }
        var proof = result.message().mow().orElseThrow();
        assertThat(proof.logicalRows().count()).isEqualTo(expected.size());
        assertThat(result.input().physicalObjects()).isEqualTo(group.inputs().size());
        assertThat(result.output().physicalObjects()).isEqualTo(proof.effect().physicalOutputs().size());
        var receipt = verifyMowReceiptBoundary(result.message());
        var stage = PaimonCompactionStageMessage.decodeMow(table, parent, group, receipt, () -> {});
        assertThat(reload(catalog).latestSnapshot().orElseThrow().uuid()).isEqualTo(parent.uuid());
        try (var commit = table.newCommit(user)) {
            commit.withOperation(Snapshot.Operation.WRITE);
            commit.commit(List.of(PaimonCommitMessageCodec.decode(result.message().wire())));
        }
        var compacted = reload(catalog).latestSnapshot().orElseThrow();
        assertThat(compacted.id()).isGreaterThan(parent.id());
        assertThat(compacted.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        verifyMowClosure(catalog, compacted, expected, !proof.effect().resultVectors().isEmpty());
        verifyMowReplacement(reload(catalog), parent, original, compacted, stage);
    }

    private static void verifyMowReplacement(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.MowSelection original, Snapshot compacted,
            PaimonCompactionStageMessage.Verified stage) throws Exception {
        var increment = ((CommitMessageImpl) stage.message()).compactIncrement();
        assertThat(increment.deletedIndexFiles()).isEmpty();
        assertThat(increment.newIndexFiles()).hasSize(1);
        var previous = original.indexes().get(0);
        var added = increment.newIndexFiles().get(0);
        assertThat(added.fileName()).isNotEqualTo(previous.fileName());
        assertThat(added.dvRanges()).isEmpty();
        var effect = stage.mow().orElseThrow().effect();
        assertThat(effect.removedIndex()).isEqualTo(previous);
        assertThat(effect.addedIndex()).isEqualTo(added);
        var candidate = PaimonManifestClosure.inspectFixedMowSelection(table, compacted, table.fileIO(),
                PaimonManifestClosure.Budget.maximum(), () -> {});
        PaimonCompactionDelta.inspectMow(table, parent, original, compacted, candidate, List.of(stage), () -> {});
        assertThat(candidate.indexes()).containsExactlyEntriesOf(Map.of(0, added));
        var retained = PaimonManifestClosure.inspectFixedMowSelection(table, parent, table.fileIO(),
                PaimonManifestClosure.Budget.maximum(), () -> {});
        assertThat(retained.indexes()).isEqualTo(original.indexes());
    }

    private static PaimonMowStageReceipt.Decoded verifyMowReceiptBoundary(
            PaimonCompactionStageMessage.Encoded message) throws Exception {
        var reference = PaimonMowStageReceipt.encode(message, 64 * 1024);
        int exactBytes = reference.getBytes(StandardCharsets.UTF_8).length;
        assertThat(PaimonMowStageReceipt.encode(message, exactBytes)).isEqualTo(reference);
        var decoded = PaimonMowStageReceipt.decode(reference, exactBytes);
        assertThat(decoded.wire()).isEqualTo(message.wire());
        assertThat(decoded.logicalRows()).isEqualTo(message.mow().orElseThrow().logicalRows());
        assertThatThrownBy(() -> PaimonMowStageReceipt.encode(message, exactBytes - 1))
                .isInstanceOf(java.io.IOException.class).hasMessage("MOW receipt exceeds admitted reference bytes");
        assertThatThrownBy(() -> PaimonMowStageReceipt.decode(reference, exactBytes - 1))
                .isInstanceOf(java.io.IOException.class).hasMessage("MOW receipt exceeds admitted reference bytes");
        return decoded;
    }

    private static void verifyMowClosure(Catalog catalog, Snapshot snapshot, Map<Integer, String> expected,
            boolean expectsVector) throws Exception {
        var table = reload(catalog);
        assertThat(PaimonRetainedMowScan.supports(table)).isTrue();
        var selected = PaimonManifestClosure.inspectFixedMowSelection(table, snapshot, table.fileIO(),
                PaimonManifestClosure.Budget.maximum(), () -> {});
        var view = table.copy(Map.of("scan.snapshot-id", Long.toString(snapshot.id())));
        var builder = view.newReadBuilder();
        var planned = builder.newScan().plan();
        var visible = new java.util.HashSet<String>();
        Map<String, DeletionFile> vectors = new HashMap<>();
        long visibleRows = 0;
        for (var split : planned.splits()) {
            var raw = (DataSplit) split;
            assertThat(raw.rawConvertible()).isTrue();
            for (int i = 0; i < raw.dataFiles().size(); i++) {
                var file = raw.dataFiles().get(i);
                assertThat(file.level()).isPositive();
                String path = PaimonDataFileExtractor.buildFilePath(raw, file);
                assertThat(visible.add(path)).isTrue();
                var deletion = raw.deletionFiles().isPresent() ? raw.deletionFiles().orElseThrow().get(i) : null;
                visibleRows = PaimonRetainedMowScan.addVisibleRows(visibleRows, file, deletion);
                if (deletion != null) {
                    vectors.put(path, deletion);
                    var unknown = new DeletionFile(deletion.path(), deletion.offset(), deletion.length(), null);
                    long missing = PaimonRetainedMowScan.addVisibleRows(0, file, unknown);
                    assertThat(PaimonRetainedMowScan.addVisibleRows(missing, file, null)).isEqualTo(-1);
                }
            }
        }
        assertThat(visibleRows).isEqualTo(expected.size());
        assertThat(visible).containsExactlyInAnyOrderElementsOf(selected.sdkFiles().entrySet().stream()
                .filter(entry -> entry.getValue().level() > 0).map(Map.Entry::getKey).toList());
        assertThat(vectors.keySet()).containsExactlyInAnyOrderElementsOf(selected.vectors().keySet());
        assertThat(vectors.isEmpty()).isEqualTo(!expectsVector);
        for (var entry : vectors.entrySet()) {
            var official = entry.getValue();
            var found = selected.vectors().get(entry.getKey());
            assertThat(found.path()).isEqualTo(official.path());
            assertThat(found.offset()).isEqualTo(official.offset());
            assertThat(found.length()).isEqualTo(official.length());
            assertThat(found.cardinality()).isEqualTo(official.cardinality());
            assertThat(selected.physical().objects()).anyMatch(object ->
                    object.uri().equals(official.path()) && object.expectedBytes() >= official.offset()
                            + official.length());
        }
        var rows = new HashMap<Integer, String>();
        try (var reader = builder.newRead().createReader(planned).toCloseableIterator()) {
            while (reader.hasNext()) {
                var row = reader.next();
                assertThat(rows.put(row.getInt(0), row.getString(1).toString())).isNull();
            }
        }
        assertThat(rows).isEqualTo(expected);
    }

    private record SdkFile(DataFileMeta file, DeletionFile deletion) {}

    private static void verifyRead(Catalog catalog, Snapshot snapshot, Map<Integer, String> expected,
            boolean merge, int physicalFiles, int deletionFiles) throws Exception {
        var table = reload(catalog);
        assertThat(table.snapshotManager().snapshot(snapshot.id()).uuid()).isEqualTo(snapshot.uuid());
        var view = table.copy(Map.of("scan.snapshot-id", Long.toString(snapshot.id())));
        var builder = view.newReadBuilder();
        var plan = builder.newScan().plan();
        var sdkFiles = new HashMap<String, SdkFile>();
        for (var split : plan.splits()) {
            var data = (DataSplit) split;
            assertThat(data.rawConvertible()).isEqualTo(!merge);
            for (int index = 0; index < data.dataFiles().size(); index++) {
                var file = data.dataFiles().get(index);
                DeletionFile deletion = data.deletionFiles().isPresent()
                        ? data.deletionFiles().orElseThrow().get(index) : null;
                assertThat(sdkFiles.put(PaimonDataFileExtractor.buildFilePath(data, file),
                        new SdkFile(file, deletion))).isNull();
            }
        }
        assertThat(sdkFiles).hasSize(physicalFiles);
        assertThat(sdkFiles.values().stream().filter(file -> file.deletion() != null)).hasSize(deletionFiles);
        var rows = new HashMap<Integer, String>();
        try (var reader = builder.newRead().createReader(plan).toCloseableIterator()) {
            while (reader.hasNext()) {
                var row = reader.next();
                assertThat(rows.put(row.getInt(0), row.getString(1).toString())).isNull();
            }
        }
        assertThat(rows).isEqualTo(expected);

        try (var registry = new PaimonSplitRegistry()) {
            var metadata = new PaimonMetadata(catalog, "fixture", registry);
            var session = new ReadSession();
            metadata.beginQuery(session);
            var selector = (PaimonTableHandle) metadata.getTableHandle(session, new SchemaTableName("db", "events"));
            var binding = metadata.bindRead(session, selector.withTimeTravelSnapshot(Long.toString(snapshot.id())));
            var source = new PaimonSplitManager(metadata.getCatalogName(), catalog, registry).getBoundSplits(null, session, metadata, binding,
                    DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard());
            var splits = source.getNextBatch(16).stream().map(PaimonSplit.class::cast).toList();
            assertThat(splits).hasSize(merge ? 1 : physicalFiles);
            var nativeFiles = new HashMap<String, PhysicalFileReference>();
            for (var split : splits) {
                assertThat(split.needsMerge()).isEqualTo(merge);
                var detail = DataSplitProtoCodec.fileDetail(split.toDataSplit()).getPaimon();
                assertThat(detail.getNeedsMerge()).isEqualTo(merge);
                assertThat(detail.getDeletionVectorsEnabled()).isTrue();
                assertThat(detail.getPrimaryKeysList()).containsExactly("id");
                assertThat(detail.getSnapshotId()).isEqualTo(snapshot.id());
                for (var level : detail.getLsmLevelsList()) {
                    for (var file : level.getFilesList()) {
                        assertThat(nativeFiles.put(file.getOpaqueLocation(), file)).isNull();
                    }
                }
            }
            assertThat(nativeFiles.keySet()).isEqualTo(sdkFiles.keySet());
            sdkFiles.forEach((path, sdk) -> verifyWireFile(nativeFiles.get(path), sdk));
            metadata.validateReadBinding(session, binding);
        }
    }

    private static void verifyWireFile(PhysicalFileReference nativeFile, SdkFile sdk) {
        var file = sdk.file();
        var scan = nativeFile.getScan();
        assertThat(nativeFile.getFileSize()).isEqualTo(file.fileSize());
        assertThat(nativeFile.getMinSequenceNumber()).isEqualTo(file.minSequenceNumber());
        assertThat(nativeFile.getMaxSequenceNumber()).isEqualTo(file.maxSequenceNumber());
        assertThat(scan.getPhysicalRows()).isEqualTo(file.rowCount());
        assertThat(scan.getRowStart()).isZero();
        assertThat(scan.getRowEnd()).isEqualTo(file.rowCount());
        assertThat(scan.getFileSchemaId()).isEqualTo(file.schemaId());
        assertThat(scan.getSchemaEvolution().getColumnMappingsList()).extracting(mapping -> mapping.getTargetName())
                .contains("id", "value");
        assertThat(scan.hasDeletionVector()).isEqualTo(sdk.deletion() != null);
        if (sdk.deletion() != null) {
            var dv = scan.getDeletionVector();
            assertThat(dv.getOpaqueLocation()).isEqualTo(sdk.deletion().path());
            assertThat(dv.getByteOffset()).isEqualTo(sdk.deletion().offset());
            assertThat(dv.getByteLength()).isEqualTo(sdk.deletion().length());
            assertThat(dv.getPhysicalRows()).isEqualTo(file.rowCount());
            assertThat(dv.getCardinality()).isEqualTo(sdk.deletion().cardinality());
        }
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private static GenericRow row(RowKind kind, int id, String value) {
        return GenericRow.ofKind(kind, id, BinaryString.fromString(value));
    }

    private void write(FileStoreTable table, GenericRow... rows) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var io = new IOManagerImpl(directory.resolve("spill").toString());
                var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.withIOManager(io);
            for (var value : rows) writer.write(value);
            commit.commit(writer.prepareCommit());
        }
    }

    private static final class ReadSession implements ConnectorSession, ConnectorQueryAuthority {
        @Override public String queryId() { return "paimon-dv-history"; }
        @Override public boolean isClosed() { return false; }
        @Override public void requireDrained() { throw new AssertionError("Read planning cannot claim cleanup"); }
        @Override public ConnectorQueryOperation enterOperation() { return () -> {}; }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("fixture"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of(); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(this); }
    }
}

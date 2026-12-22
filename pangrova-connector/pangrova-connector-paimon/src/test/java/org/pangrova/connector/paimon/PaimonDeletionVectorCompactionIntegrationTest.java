package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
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
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.handle.PaimonSplit;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.connector.paimon.scan.PaimonDataFileExtractor;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.PhysicalFileReference;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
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
        verifyLookupCompaction(false, false);
    }

    @Test
    void lookupCandidateReopensTheSameDataIndexAndChangelogEffects() throws Exception {
        verifyLookupCompaction(true, false);
    }

    @Test
    void originalLookupReadUsesItsSignedDataGrantAndExactSdkVectorBeforeMerge() throws Exception {
        verifyLookupCompaction(false, true);
    }

    @Test
    void lookupWorkerPromotesOnlyThePendingRunAndMasksOneRetainedRow() throws Exception {
        var options = new Options();
        options.setString("warehouse", directory.resolve("lookup-promotion").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("value", DataTypes.STRING()).primaryKey("id")
                    .option("bucket", "1").option("file.format", "parquet")
                    .option("deletion-vectors.enabled", "true").option("deletion-vectors.merge-on-read", "true")
                    .option(CoreOptions.INDEX_FILE_IN_DATA_FILE_DIR.key(), "false")
                    .option("changelog-producer", "lookup").option("write-only", "true").build(), false);
            var input = new HashMap<Integer, String>();
            for (int i = 1; i <= 129; i++) {
                input.put(i, UUID.nameUUIDFromBytes(("key-" + i).getBytes(StandardCharsets.UTF_8)).toString());
            }
            write(reload(catalog), row(RowKind.INSERT, 1, "before"));
            write(reload(catalog), input.entrySet().stream().sorted(Map.Entry.comparingByKey())
                    .map(e -> row(RowKind.INSERT, e.getKey(), e.getValue())).toArray(GenericRow[]::new));
            var base = stageLookup(catalog, false);
            var original = base.data().sdkFiles().keySet().iterator().next();
            assertThat(base.data().sdkFiles()).hasSize(1);
            write(reload(catalog), row(RowKind.INSERT, 1, "updated"));
            input.put(1, "updated");
            var promoted = stageLookup(catalog, true);
            assertThat(promoted.data().vectors()).containsOnlyKeys(original);
            assertThat(promoted.data().vectors().get(original).cardinality()).isEqualTo(1L);
            assertThat(promoted.data().sdkFiles()).containsEntry(original, base.data().sdkFiles().get(original));
            var snapshot = reload(catalog).latestSnapshot().orElseThrow();
            verifyRead(catalog, snapshot, input, false, 2, 1);
            var data = promoted.data();
            var files = List.copyOf(data.sdkFiles().values());
            assertThat(files).extracting(DataFileMeta::level).doesNotHaveDuplicates();
            assertThat(PaimonRetainedMergeScan.knownRows(files)).isEqualTo(-1);
            assertThat(PaimonRetainedMergeScan.knownLookupRows(files)).isEqualTo(input.size() + 1L);
            var stats = PaimonLookupMorStatistics.statistics(promoted, () -> {});
            assertThat(stats.rowCount()).isEqualTo(input.size());
            assertThat(stats.dataSize()).isEqualTo(files.stream().mapToLong(DataFileMeta::fileSize).sum());

            var vector = data.vectors().get(original);
            var unknown = new DeletionFile(vector.path(), vector.offset(), vector.length(), null);
            var partial = new PaimonManifestClosure.MowSelection(data.tableRoot(), data.snapshotId(), data.schemaId(),
                    data.physical(), data.sdkFiles(), Map.of(original, unknown), data.indexes());
            var incomplete = new PaimonManifestClosure.LookupMorSelection(
                    promoted.snapshotUuid(), partial, promoted.changelog());
            var uncertain = PaimonLookupMorStatistics.statistics(incomplete, () -> {});
            assertThat(uncertain.rowCount()).isEqualTo(-1);
            assertThat(uncertain.dataSize()).isEqualTo(stats.dataSize());
        }
    }

    private PaimonManifestClosure.LookupMorSelection stageLookup(Catalog catalog, boolean incremental)
            throws Exception {
        var table = reload(catalog);
        var parent = table.latestSnapshot().orElseThrow();
        var selected = PaimonManifestClosure.inspectLookupMor(table, parent, table.fileIO(),
                PaimonManifestClosure.Budget.maximum(), () -> {});
        var budget = new PaimonCompactionGroupBudget(16, 16L << 20, 16, 16L << 20);
        var owner = Sha256Digests.sha256Hex("lookup-stage-" + parent.id());
        try (var stage = PaimonAppendCompactionStage.lookupMor(table, parent, selected, 0, owner,
                directory.resolve("stage-" + parent.id()), budget, 64 * 1024L, () -> {})) {
            var result = stage.execute(() -> {});
            var message = (CommitMessageImpl) PaimonCommitMessageCodec.decode(result.message().wire());
            var verified = result.lookup().orElseThrow();
            assertThat(verified.changelog()).hasSize(1);
            assertThat(result.message().removed()).hasSize(incremental ? 1 : 2)
                    .containsExactlyElementsOf(verified.removed());
            if (incremental) {
                assertThat(verified.vectors()).hasSize(1);
                var group = PaimonLookupMorCompactionInputs.group(table, parent, selected, 0, 16,
                        16L << 20, () -> {});
                verifyLookupOutputSlots(table, parent, group, verified);
                var effect = message.compactIncrement();
                var stripped = new CommitMessageImpl(message.partition(), message.bucket(), message.totalBuckets(),
                        message.newFilesIncrement(), new org.apache.paimon.io.CompactIncrement(effect.compactBefore(),
                        effect.compactAfter(), effect.changelogFiles(), List.of(), List.of()),
                        message.checkFromSnapshot());
                var missing = PaimonLookupMorCompactionEffect.verify(
                        table, parent, selected, group, stripped, 16, 16L << 20, () -> {});
                try (var io = new IOManagerImpl(directory.resolve("lookup-reject").toString())) {
                    assertThatThrownBy(() -> PaimonLookupMorCompactionEffect.verifyLogicalRows(
                            table, parent, group, missing, io, 64 * 1024L, () -> {}))
                            .isInstanceOf(java.io.IOException.class).hasMessageContaining("duplicate visible rows");
                }
            }
            try (var commit = table.newCommit(owner)) {
                commit.withOperation(Snapshot.Operation.WRITE);
                commit.commit(List.of(message));
            }
            var reopened = reload(catalog);
            var snapshot = reopened.latestSnapshot().orElseThrow();
            var successor = PaimonManifestClosure.inspectLookupMor(reopened, snapshot, reopened.fileIO(),
                    PaimonManifestClosure.Budget.maximum(), () -> {});
            PaimonCompactionDelta.inspectLookupMor(reopened, parent, selected, snapshot,
                    successor, List.of(message), () -> {});
            return successor;
        }
    }

    private void verifyLookupCompaction(boolean publishDetached, boolean retainedRead) throws Exception {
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
            if (retainedRead) {
                // Disable the background compactor for just this writer. The accepted files all
                // keep their actual schema ID, including the original indexed Parquet member.
                writeLookupChanges(reload(catalog).copy(Map.of(CoreOptions.WRITE_ONLY.key(), "true")), initial.get(4));
            } else {
                catalog.alterTable(TABLE, List.of(SchemaChange.setOption("write-only", "true")), false);
                writeLookupChanges(reload(catalog), initial.get(4));
            }
            var mixed = reload(catalog).latestSnapshot().orElseThrow();
            var expected = new HashMap<>(withDv);
            expected.put(1, "new-aa");
            expected.remove(4);
            verifyRead(catalog, mixed, expected, true, 3, 1);

            var current = reload(catalog);
            var original = PaimonManifestClosure.inspectLookupMor(current, mixed, current.fileIO(),
                    PaimonManifestClosure.Budget.maximum(), () -> {});
            assertThat(original.data().sdkFiles()).hasSize(3);
            assertThat(original.data().vectors()).hasSize(1);
            assertThat(original.changelog()).isEmpty();
            assertThat(PaimonLookupMorStatistics.statistics(original, () -> {}).rowCount()).isEqualTo(-1);
            if (retainedRead) {
                assertThat(mixed.schemaId()).isZero();
                assertThat(original.data().sdkFiles().values()).allMatch(file -> file.schemaId() == mixed.schemaId());
                PaimonRetainedMaintenanceAssertions.verifyLookupOriginalVersions(
                        current, mixed, original, StorageType.S3, -1);
                return;
            }
            if (publishDetached) {
                for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
                    PaimonRetainedMaintenanceAssertions.verifyLookupOriginalVersions(
                            current, mixed, original, provider, -1);
                }
                var budget = new PaimonCompactionGroupBudget(16, 16 * 1024 * 1024L, 16, 16 * 1024 * 1024L);
                try (var stage = PaimonAppendCompactionStage.lookupMor(current, mixed, original, 0,
                        lookupOwner(), directory.resolve("lookup-shared-stage"), budget, 64 * 1024L, () -> {})) {
                    var result = stage.execute(() -> {});
                    assertThat(result.input().physicalObjects()).isEqualTo(4);
                    assertThat(result.output().physicalObjects()).isEqualTo(3);
                    var message = (CommitMessageImpl) PaimonCommitMessageCodec.decode(result.message().wire());
                    verifyLookupSuccessor(catalog, current, mixed, original, message, expected);
                }
                return;
            }
            verifyLookupDetachedEffects(current, mixed, original);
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
                var resultView = reload(catalog);
                var closure = PaimonManifestClosure.inspectLookupMor(resultView, compacted, resultView.fileIO(),
                        PaimonManifestClosure.Budget.maximum(), () -> {});
                assertThat(closure.data().sdkFiles()).hasSize(1);
                assertThat(closure.data().vectors()).isEmpty();
                var changes = closure.changelog().orElseThrow();
                assertThat(changes.rows()).isEqualTo(3);
                assertThat(closure.completeObjects()).doesNotHaveDuplicates().containsAll(changes.objects());
                assertThat(reload(catalog).coreOptions().writeOnly()).isTrue();
                verifyRead(catalog, compacted, expected, false, 1, 0);
                verifyRead(catalog, mixed, expected, true, 3, 1);
                verifyRead(catalog, dvSnapshot, withDv, false, 2, 1);
                verifyRead(catalog, snapshot, initial, false, 1, 0);
                var replay = metadata.executeCompaction(null, Map.of("arg0", "db.events"), run).get(0);
                assertThat(replay.getLong("committed_snapshot_id")).isEqualTo(compacted.id());
                assertThat(reload(catalog).latestSnapshot().orElseThrow().uuid()).isEqualTo(compacted.uuid());
                verifyLookupChangelog(catalog, registry, mixed, compacted, initial.get(4));
            }
        }
    }

    private void writeLookupChanges(FileStoreTable ingestion, String deleted) throws Exception {
        String writerId = Sha256Digests.sha256Hex("lookup-retained-input");
        try (var disk = new IOManagerImpl(directory.resolve(writerId).toString());
                var writer = ingestion.newWrite(writerId); var commit = ingestion.newCommit(writerId)) {
            writer.withIOManager(disk);
            writer.write(row(RowKind.UPDATE_AFTER, 1, "new-aa"));
            writer.write(row(RowKind.DELETE, 4, deleted));
            commit.withOperation(Snapshot.Operation.WRITE);
            commit.commit(writer.prepareCommit());
        }
    }

    private CommitMessageImpl verifyLookupDetachedEffects(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.LookupMorSelection original) throws Exception {
        long maxBytes = 16 * 1024 * 1024L;
        var group = PaimonLookupMorCompactionInputs.group(table, parent, original, 0, 16, maxBytes, () -> {});
        assertThat(group.files()).hasSize(3);
        assertThat(group.vectors()).hasSize(1);
        assertThat(group.inputs()).hasSize(4);
        assertThatThrownBy(() -> PaimonLookupMorCompactionInputs.group(table, parent, original,
                0, 3, maxBytes, () -> {})).isInstanceOf(java.io.IOException.class)
                .hasMessageContaining("object bound");
        var dedicated = table.copy(Map.of(CoreOptions.WRITE_ONLY.key(), "false"));
        try (var spill = new IOManagerImpl(directory.resolve("lookup-owner-spill").toString());
                var writer = dedicated.newWrite(lookupOwner())) {
            writer.withIOManager(spill);
            writer.withWriteRestore(new org.apache.paimon.operation.FileSystemWriteRestore(
                    dedicated.coreOptions(), dedicated.snapshotManager(), dedicated.store().newScan(),
                    dedicated.store().newIndexFileHandler(), parent.id()));
            writer.compact(BinaryRow.EMPTY_ROW, group.bucket(), true);
            var stageMessages = writer.prepareCommit();
            assertThat(stageMessages).hasSize(1);
            var verified = PaimonLookupMorCompactionEffect.verify(
                    table, parent, original, group, stageMessages.get(0), 16, maxBytes, () -> {});
            assertThat(verified.data()).hasSize(1);
            assertThat(verified.changelog()).hasSize(1);
            assertThat(verified.indexes()).hasSize(1).doesNotContainAnyElementsOf(verified.changelog());
            assertThat(verified.events()).isEqualTo(3);
            verifyLookupOutputSlots(table, parent, group, verified);
            var logical = PaimonLookupMorCompactionEffect.verifyLogicalRows(table, parent, group,
                    verified, spill, 64 * 1024L, () -> {});
            assertThat(logical.count()).isEqualTo(998L);
            assertThat(verified.data()).doesNotContainAnyElementsOf(verified.changelog());
            assertThatThrownBy(() -> PaimonLookupMorCompactionEffect.verify(
                    table, parent, original, group, stageMessages.get(0), 1, maxBytes, () -> {}))
                    .isInstanceOf(java.io.IOException.class).hasMessageContaining("physical output");
            assertThat(table.snapshotManager().latestSnapshot().uuid()).isEqualTo(parent.uuid());
            byte[] canonical = PaimonCommitMessageCodec.encode(stageMessages.get(0));
            return (CommitMessageImpl) PaimonCommitMessageCodec.decode(canonical);
        }
    }

    private static String lookupOwner() { return Sha256Digests.sha256Hex("original-lookup-owner"); }

    private static void verifyLookupSuccessor(Catalog catalog, FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.LookupMorSelection original, CommitMessageImpl stage, Map<Integer, String> expected)
            throws Exception {
        try (var commit = table.newCommit(lookupOwner())) {
            commit.withOperation(Snapshot.Operation.WRITE);
            commit.commit(List.of(stage));
        }
        var readback = reload(catalog);
        var successor = readback.latestSnapshot().orElseThrow();
        var selected = PaimonManifestClosure.inspectLookupMor(readback, successor, readback.fileIO(),
                PaimonManifestClosure.Budget.maximum(), () -> {});
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            PaimonRetainedMaintenanceAssertions.verifyLookupOriginalVersions(
                    readback, successor, selected, provider, expected.size());
        }
        PaimonCompactionDelta.inspectLookupMor(readback, parent, original, successor, selected, List.of(stage),
                () -> {});
        assertThatThrownBy(() -> PaimonCompactionDelta.inspectLookupMor(
                readback, parent, original, successor, selected, List.of(stage, stage), () -> {}))
                .isInstanceOf(java.io.IOException.class).hasMessageContaining("repeats");
        verifyRead(catalog, successor, expected, false, 1, 0);
    }

    private static void verifyLookupOutputSlots(FileStoreTable table, Snapshot parent,
            PaimonLookupMorCompactionInputs.Group group, PaimonLookupMorCompactionEffect.Verified verified) {
        String root = "s3://bucket/root/events";
        var scope = new CatalogObjectMembership.Scope("a".repeat(64), root);
        var owner = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "lookup-stage", 1),
                "tenant", UUID.randomUUID(), "main", "db", "events", scope, parent.schemaId(),
                PaimonTableIdentity.schemaFingerprint(table.schema()));
        var plan = new org.pangrova.protocol.catalog.PaimonStagedObject.Plan(
                owner, UUID.randomUUID(), parent.id(), "b".repeat(64));
        var sealed = new org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference(parent.id(),
                plan.parentRevision(), group.bucket(), group.files().size(), group.inputs().size(), group.bytes(),
                "c".repeat(64), "d".repeat(64));
        var issued = new CompactionPlan.Group(0,
                new CompactionPlan.Scope("1".repeat(64), "2".repeat(64), java.util.OptionalInt.of(group.bucket())),
                sealed.digest(), sealed.wire(), sealed.dataFiles(), sealed.bytes(), sealed.bytes());
        var replacement = new org.pangrova.protocol.catalog.PaimonStagedObject.Plan(
                owner, UUID.randomUUID(), parent.id(), plan.fingerprint());
        var outputs = Map.of(
                org.pangrova.protocol.catalog.enums.PaimonLookupOutputRole.DATA, verified.data(),
                org.pangrova.protocol.catalog.enums.PaimonLookupOutputRole.CHANGELOG,
                verified.changelog(),
                org.pangrova.protocol.catalog.enums.PaimonLookupOutputRole.DELETION_VECTOR,
                verified.indexes());
        outputs.forEach((role, objects) -> objects.forEach(object -> {
            String uri = root + object.uri().substring(table.location().toString().length());
            assertThat(PaimonReservedObjectWriter.ownsDeletionIndex(plan, issued, uri))
                    .isEqualTo(role == org.pangrova.protocol.catalog.enums.PaimonLookupOutputRole.DELETION_VECTOR);
            assertThat(PaimonReservedObjectWriter.ownsDeletionIndex(replacement, issued, uri)).isFalse();
            assertThat(PaimonReservedObjectWriter.ownsDeletionIndex(plan, issued, uri.replace("/root/", "/other/")))
                    .isFalse();
            outputs.keySet().forEach(candidate -> assertThat(sealed.ownsOutput(plan, uri, candidate))
                    .as("exact SDK role %s for %s", candidate, uri).isEqualTo(role == candidate));
        }));
    }

    private record LookupChange(String kind, int key, String value) {}

    private static void verifyLookupChangelog(Catalog catalog, PaimonSplitRegistry registry, Snapshot previous,
            Snapshot compacted, String deleted) throws Exception {
        var current = reload(catalog);
        var inventory = PaimonManifestClosure.inspectLookupChangelog(current, compacted, current.fileIO(),
                PaimonManifestClosure.Budget.maximum(), () -> {});
        assertThat(inventory.rows()).isEqualTo(3);
        assertThat(inventory.files()).isNotEmpty().allMatch(file -> file.bucket() == 0);
        assertThat(inventory.objects()).extracting(CatalogObjectMembership.Required::uri)
                .containsAll(inventory.files().stream().map(PaimonManifestClosure.ChangelogFile::uri).toList())
                .doesNotHaveDuplicates();
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            verifyLookupRetainedVersions(current, compacted, inventory, provider);
        }
        var tight = new PaimonManifestClosure.Budget(1, 100, 100, 100, 100_000);
        assertThatThrownBy(() -> PaimonManifestClosure.inspectLookupChangelog(
                current, compacted, current.fileIO(), tight, () -> {})).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PaimonManifestClosure.inspectLookupChangelog(
                current, previous, current.fileIO(), PaimonManifestClosure.Budget.maximum(), () -> {}))
                .isInstanceOf(IllegalArgumentException.class);
        // The retained batch result cannot prove that compaction emitted one before/after pair and one delete.
        String range = previous.id() + "," + compacted.id();
        catalog.alterTable(TABLE, List.of(
                SchemaChange.setOption("scan.mode", "incremental"),
                SchemaChange.setOption("incremental-between", range),
                SchemaChange.setOption(CoreOptions.INCREMENTAL_BETWEEN_SCAN_MODE.key(), "changelog")), false);
        var selected = reload(catalog);
        var reader = selected.newReadBuilder();
        var official = new ArrayList<LookupChange>();
        try (var rows = reader.newRead().createReader(reader.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                official.add(new LookupChange(row.getRowKind().name(), row.getInt(0), row.getString(1).toString()));
            }
        }
        var metadata = new PaimonMetadata(catalog, "lookup", registry);
        var session = new ReadSession();
        var handle = metadata.getTableHandle(session, new SchemaTableName("db", "events"));
        var observed = metadata.getSystemTable(session, handle, "audit_log").orElseThrow().rows().stream()
                .map(row -> new LookupChange(row.getString("row_kind"), Integer.parseInt(row.getString("id")),
                        row.getString("value"))).toList();
        assertThat(observed).containsExactlyInAnyOrderElementsOf(official);
        assertThat(observed).containsExactlyInAnyOrder(
                new LookupChange("UPDATE_BEFORE", 1, "aa"),
                new LookupChange("UPDATE_AFTER", 1, "new-aa"),
                new LookupChange("DELETE", 4, deleted));
        assertThat(observed.stream().filter(change -> change.key() == 1).map(LookupChange::kind).toList())
                .containsExactly("UPDATE_BEFORE", "UPDATE_AFTER");
        assertThat(reload(catalog).snapshotManager().latestSnapshot().uuid()).isEqualTo(compacted.uuid());
    }

    private static void verifyLookupRetainedVersions(FileStoreTable table, Snapshot compacted,
            PaimonManifestClosure.LookupChangelogSelection inventory, StorageType provider) throws Exception {
        var fixture = new PaimonSharedObjectFileIOTest.Owner(provider, false);
        var profile = PaimonSharedObjectFileIOTest.location(fixture).profile();
        String tableRoot = (provider == StorageType.S3 ? "s3" : "oss") + "://bucket/root/events";
        var location = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE, provider, tableRoot,
                profile.endpoint(), profile.region(), profile.credentials(), profile.options());
        var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), tableRoot);
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "lookup-stage", 1),
                "tenant", UUID.randomUUID(), "main", "db", "events", scope, compacted.schemaId(),
                PaimonTableIdentity.schemaFingerprint(table.schema()));
        var names = new ArrayList<>(inventory.objects().stream().map(CatalogObjectMembership.Required::uri).toList());
        names.add(table.schemaManager().toSchemaPath(compacted.schemaId()).toString());
        var objects = new HashMap<String, PaimonRetainedObjects.Member>();
        for (String uri : names) {
            String relative = uri.substring(table.location().toString().length() + 1);
            byte[] payload;
            try (var input = table.fileIO().newInputStream(new org.apache.paimon.fs.Path(uri))) {
                payload = input.readAllBytes();
            }
            String exactVersion = "old-" + Sha256Digests.sha256Hex(relative);
            fixture.store.replace(relative, exactVersion, payload);
            fixture.store.replace(relative, "new-" + Sha256Digests.sha256Hex(relative), new byte[payload.length]);
            objects.put(tableRoot + "/" + relative, new PaimonRetainedObjects.Member(scope.namespaceId(),
                    location.exactRevision(relative, exactVersion, payload.length), Sha256Digests.sha256Hex(payload)));
        }
        var publication = new PaimonRetainedPublication(root, UUID.randomUUID(), compacted.id(),
                "a".repeat(64), "b".repeat(64), "c".repeat(64), objects.size());
        var head = PaimonCatalogAppendSession.head(root, publication.revision(), publication.snapshot());
        try (var historical = PaimonSharedObjectFileIO.retained(tableRoot, location, fixture,
                new PaimonRetainedObjects(scope, objects))) {
            var bound = PaimonRetainedSchema.open(head, root.schemaFingerprint(), compacted, historical,
                    PaimonManifestClosure.Budget.maximum());
            var verified = PaimonSnapshotCommitPolicy.lookupChangelogMembership(head, compacted, bound, historical,
                    publication, () -> {});
            assertThat(verified.selected().rows()).isEqualTo(inventory.rows());
            assertThat(verified.receipts()).hasSameSizeAs(inventory.objects())
                    .allMatch(receipt -> receipt.revision().versionId().startsWith("old-"));
            var events = new ArrayList<LookupChange>();
            PaimonRetainedLookupChangelog.read(bound.table(), compacted, verified, () -> {}, (ordinal, row) -> {
                assertThat(ordinal).isEqualTo(events.size());
                events.add(new LookupChange(row.getRowKind().name(), row.getInt(0), row.getString(1).toString()));
            });
            assertThat(events).hasSize(3);
            assertThat(events.stream().filter(event -> event.key() == 1).toList()).containsExactly(
                    new LookupChange("UPDATE_BEFORE", 1, "aa"), new LookupChange("UPDATE_AFTER", 1, "new-aa"));
            assertThat(events.stream().filter(event -> event.key() == 4).map(LookupChange::kind))
                    .containsExactly("DELETE");
            var stale = new PaimonRetainedPublication(root, UUID.randomUUID(), compacted.id(),
                    publication.fingerprint(), publication.requestSha256(), publication.membershipSha256(),
                    publication.memberCount());
            assertThatThrownBy(() -> PaimonSnapshotCommitPolicy.lookupChangelogMembership(
                    head, compacted, bound, historical, stale, () -> {}))
                    .isInstanceOf(java.io.IOException.class).hasMessageContaining("original pinned COMPACT");
        }
        assertThat(fixture.store.heads).isZero();
        assertThat(fixture.store.lists).isZero();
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

    @Test
    void writeOnlyMowOnePendingFileThenOverlappingKeysBecomeVisibleOnlyAfterEachRewrite() throws Exception {
        var options = new Options();
        options.setString("warehouse", directory.resolve("mow-pending").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("value", DataTypes.STRING()).primaryKey("id").option("bucket", "1")
                    .option("file.format", "parquet").option("deletion-vectors.enabled", "true")
                    .option("deletion-vectors.merge-on-read", "false").option("write-only", "true")
                    .option(org.apache.paimon.CoreOptions.INDEX_FILE_IN_DATA_FILE_DIR.key(), "false")
                    .build(), false);
            write(reload(catalog), row(RowKind.INSERT, 1, "original"), row(RowKind.INSERT, 2, "two"));
            var first = reload(catalog).latestSnapshot().orElseThrow();
            verifyMowClosure(catalog, first, Map.of(), false);
            var visible = publishPending(catalog, first, 1, Map.of(1, "original", 2, "two"));
            write(reload(catalog), row(RowKind.INSERT, 1, "new"), row(RowKind.INSERT, 3, "three"));
            var next = reload(catalog).latestSnapshot().orElseThrow();
            verifyMowClosure(catalog, next, Map.of(1, "original", 2, "two"), false);
            publishPending(catalog, next, 2, Map.of(1, "new", 2, "two", 3, "three"));
            verifyMowClosure(catalog, visible, Map.of(1, "original", 2, "two"), false);
            verifyMowClosure(catalog, first, Map.of(), false);
        }
    }

    @Test
    void pendingLevelZeroPromotesWithOriginalIndexAndCompactsAgain() throws Exception {
        var options = new Options();
        options.setString("warehouse", directory.resolve("pending-dv").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("value", DataTypes.STRING()).primaryKey("id").option("bucket", "1")
                    .option("file.format", "parquet").option("deletion-vectors.enabled", "true")
                    .option("deletion-vectors.merge-on-read", "false").option("write-only", "true")
                    .option(org.apache.paimon.CoreOptions.INDEX_FILE_IN_DATA_FILE_DIR.key(), "false")
                    .build(), false);
            var initial = new HashMap<Integer, String>();
            for (int i = 0; i < 128; i++) {
                initial.put(i, UUID.nameUUIDFromBytes(("original-" + i).getBytes(StandardCharsets.UTF_8)).toString());
            }
            write(reload(catalog), initial.entrySet().stream().sorted(Map.Entry.comparingByKey())
                    .map(entry -> row(RowKind.INSERT, entry.getKey(), entry.getValue())).toArray(GenericRow[]::new));
            var first = reload(catalog).latestSnapshot().orElseThrow();
            var visible = publishPending(catalog, first, 1, initial);
            write(reload(catalog), row(RowKind.INSERT, 1, "new"));
            var next = reload(catalog).latestSnapshot().orElseThrow();
            var updated = new HashMap<>(initial);
            updated.put(1, "new");
            var indexed = publishPending(catalog, next, 2, updated);
            verifyMowClosure(catalog, indexed, updated, true);
            verifyMowMaintenance(catalog, indexed, updated);
            verifyMowClosure(catalog, visible, initial, false);
            verifyMowClosure(catalog, indexed, updated, true);
        }
    }

    private Snapshot publishPending(Catalog catalog, Snapshot parent, int dataFiles, Map<Integer, String> expected)
            throws Exception {
        var table = reload(catalog);
        var original = PaimonManifestClosure.inspectFixedMowSelection(table, parent, table.fileIO(),
                PaimonManifestClosure.Budget.maximum(), () -> {});
        assertThat(original.bucketFiles(0)).hasSize(dataFiles);
        var budget = new PaimonCompactionGroupBudget(16, 16L * 1024 * 1024, 16, 16L * 1024 * 1024);
        String user = "mow-compact-" + parent.id();
        PaimonAppendCompactionStage.Result result;
        try (var stage = PaimonAppendCompactionStage.fixedMow(table, parent, original, 0,
                user, directory.resolve("mow-spill"), budget, 64 * 1024, () -> {})) {
            result = stage.execute(() -> {});
        }
        var proof = result.message().mow().orElseThrow();
        assertThat(proof.logicalRows().count()).isEqualTo(expected.size());
        assertThat(result.output().physicalObjects()).isPositive();
        if (!proof.effect().resultVectors().isEmpty()) {
            var group = PaimonMowCompactionEffects.group(table, parent, original, 0,
                    budget.maxInputObjects(), budget.maxInputBytes(), () -> {});
            var message = (CommitMessageImpl) PaimonCommitMessageCodec.decode(result.message().wire());
            rejectMissingMowEvidence(table, parent, group, message);
        }
        try (var commit = table.newCommit(user)) {
            commit.withOperation(Snapshot.Operation.WRITE);
            commit.commit(List.of(PaimonCommitMessageCodec.decode(result.message().wire())));
        }
        var compacted = reload(catalog).latestSnapshot().orElseThrow();
        assertThat(compacted.id()).isGreaterThan(parent.id());
        assertThat(compacted.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        verifyMowClosure(catalog, compacted, expected, !proof.effect().resultVectors().isEmpty());
        return compacted;
    }

    private void rejectMissingMowEvidence(FileStoreTable table, Snapshot parent,
            PaimonMowCompactionEffects.Group group, CommitMessageImpl message) throws Exception {
        var effect = message.compactIncrement();
        var withoutVector = new CommitMessageImpl(message.partition(), message.bucket(), message.totalBuckets(),
                message.newFilesIncrement(), new org.apache.paimon.io.CompactIncrement(effect.compactBefore(),
                effect.compactAfter(), List.of(), List.of(), List.of()), message.checkFromSnapshot());
        try (var io = new IOManagerImpl(directory.resolve("rejected-index").toString())) {
            assertThatThrownBy(() -> PaimonMowCompactionEffects.verify(
                    table, parent, group, withoutVector, io, 64 * 1024, () -> {}))
                    .isInstanceOf(java.io.IOException.class).hasMessageContaining("duplicate or missing");
        }
        var visible = group.files().stream().filter(file -> file.level() > 0).toList();
        var omitted = new CommitMessageImpl(message.partition(), message.bucket(), message.totalBuckets(),
                message.newFilesIncrement(), new org.apache.paimon.io.CompactIncrement(visible,
                effect.compactAfter(), List.of(), effect.newIndexFiles(), List.of()), message.checkFromSnapshot());
        assertThatThrownBy(() -> PaimonMowCompactionEffects.inspect(table, parent, group, omitted, () -> {}))
                .isInstanceOf(java.io.IOException.class).hasMessageContaining("omitted an original pending file");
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

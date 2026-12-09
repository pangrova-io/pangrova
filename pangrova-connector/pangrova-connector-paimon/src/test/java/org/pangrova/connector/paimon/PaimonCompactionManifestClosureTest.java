package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.append.AppendCompactTask;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.operation.BaseAppendFileStoreWrite;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonAppendAuthority;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;

/** Real Paimon 2.1.1 SDK plain append compaction; structural closure only, no retained publication authority. */
class PaimonCompactionManifestClosureTest {
    @TempDir java.nio.file.Path directory;

    @Test
    void compactionPlanPreservesSeparateLogicalAndPhysicalTableIdentities() throws Exception {
        var io = new LocalFileIO();
        try (var catalog = new FileSystemCatalog(io, new Path(directory.resolve("identity-warehouse").toString()))) {
            catalog.createDatabase("db", true);
            var id = Identifier.create("db", "events");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .option("bucket", "-1").option("file.format", "parquet").build(), false);
            var table = (FileStoreTable) catalog.getTable(id);
            append(table, 10);
            append(table, 20);
            var snapshot = table.snapshotManager().latestSnapshot();
            var physical = new TableIdentity("PAIMON", table.uuid(), table.location().toString(),
                    PaimonTableIdentity.schemaFingerprint(table.schema()));
            var source = PaimonReadBinder.version(table, snapshot);
            var logical = UUID.randomUUID();
            assertThat(logical.toString()).isNotEqualTo(physical.formatTableUuid());
            var run = new ConnectorMaintenanceRun(logical, UUID.randomUUID(), "leader", 1, source.token());
            var stageBudget = new PaimonCompactionGroupBudget(16, 16_000_000, 8, 16_000_000);
            var planBudget = new CompactionPlan.Budget(4, 1_000_000, 16, 16_000_000, 16_000_000, 8, 16_000_000);
            var maintenance = new PaimonCompactionMaintenance(() -> table, stageBudget,
                    () -> directory.resolve("spill"), () -> {});
            var plan = maintenance.plan(run, physical, planBudget, () -> {});

            assertThat(plan.run().tableId()).isEqualTo(logical);
            assertThat(plan.identity().tableId()).isEqualTo(logical);
            assertThat(plan.table()).isEqualTo(physical);
            assertThat(plan.source()).isEqualTo(source);
            assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(snapshot.id());
        }
    }

    @Test
    void compactedSdkSnapshotSelectsExactLiveFilesAndAlignedSidecars() throws Exception {
        var io = new LocalFileIO();
        var budget = new PaimonManifestClosure.Budget(16_000_000, 100, 2_000, 2_000, 200_000);
        try (var catalog = new FileSystemCatalog(io, new Path(directory.resolve("warehouse").toString()))) {
            catalog.createDatabase("db", true);
            var id = Identifier.create("db", "events");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("manifest.merge-min-count", "1000")
                    .option("file-index.bloom-filter.columns", "id")
                    .option("file-index.in-manifest-threshold", "0 b").build(), false);
            var table = (FileStoreTable) catalog.getTable(id);
            append(table, 10);
            append(table, 20);
            append(table, 30);
            var parent = table.snapshotManager().latestSnapshot();
            assertThat(parent.commitKind()).isEqualTo(Snapshot.CommitKind.APPEND);
            var original = PaimonManifestClosure.inspectAppendSelection(table, parent, io, budget);
            assertThat(original.dataFiles()).hasSize(3);

            // The official SDK unbucketed append compaction task, not a synthetic
            // Snapshot or a primary-key bucket compaction.
            var files = table.newReadBuilder().newScan().plan().splits().stream()
                    .map(split -> (DataSplit) split).flatMap(split -> split.dataFiles().stream()).toList();
            var originalGroup = List.copyOf(original.dataFiles().values());
            String owner = Sha256Digests.sha256Hex("qualified-compact-fixture");
            var physicalBudget = new PaimonCompactionGroupBudget(16, 8L * 1024 * 1024, 8, 8L * 1024 * 1024);
            var encodedInputs = PaimonCompactionGroupCodec.encode(
                    table, parent, originalGroup, BinaryRow.EMPTY_ROW, files);
            var decodedInputs = PaimonCompactionGroupCodec.decode(
                    table, parent, originalGroup, encodedInputs.bytes(), encodedInputs.sha256());
            // The distributed stage uses the same metadata parser as the independent group check.
            var stageInputs = PaimonCompactionGroupCodec.decodeMetadata(
                    parent, encodedInputs.bytes(), encodedInputs.sha256());
            assertThat(stageInputs.partition()).isEqualTo(decodedInputs.partition());
            assertThat(stageInputs.files()).containsExactlyElementsOf(decodedInputs.files());
            assertThat(decodedInputs.partition()).isEqualTo(BinaryRow.EMPTY_ROW);
            assertThat(decodedInputs.files()).extracting(file -> file.fileName())
                    .containsExactlyElementsOf(files.stream().map(file -> file.fileName()).toList());
            var reencoded = PaimonCompactionGroupCodec.encode(
                    table, parent, originalGroup, decodedInputs.partition(), decodedInputs.files());
            assertThat(reencoded.bytes()).isEqualTo(encodedInputs.bytes());
            var stage = new PaimonAppendCompactionStage(table, parent, originalGroup, decodedInputs.partition(),
                    decodedInputs.files(), owner, directory.resolve("spill"), physicalBudget);
            assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(parent.id());
            var checkpoints = new java.util.concurrent.atomic.AtomicInteger();
            PaimonAppendCompactionStage.Result result;
            try (stage) {
                result = stage.execute(checkpoints::incrementAndGet);
                assertThat(checkpoints.get()).isGreaterThanOrEqualTo(4);
            }
            stage.close(); // The already joined SDK owner is idempotently closed.
            assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(parent.id());
            var staged = result.message();
            assertThat(result.input().physicalObjects()).isGreaterThan(staged.removed().size());
            assertThat(result.output().physicalObjects()).isGreaterThan(staged.produced().size());
            assertThat(result.input()).isEqualTo(observeLocalObjects(staged.removed()));
            assertThat(result.output()).isEqualTo(observeLocalObjects(staged.produced()));
            var restored = PaimonCompactionStageMessage.decode(table, parent, originalGroup, staged.wire());
            assertCanonicalMessage(restored, staged.wire());
            assertThat(restored.effect()).isEqualTo(staged.effect());
            assertThat(restored.digest()).isEqualTo(staged.digest());
            assertThat(restored.effect().removed()).hasSize(3);
            assertThat(restored.effect().produced()).hasSize(1);
            assertThat(restored.effect().produced().get(0).alignedObjects())
                    .extracting(CatalogObjectMembership.Required::uri).anyMatch(path -> path.endsWith(".index"));
            // The official message must remain sufficient after the independent
            // staging writer, executor and spill owner are all closed.
            try (var commit = table.newCommit(owner)) {
                commit.withOperation(Snapshot.Operation.WRITE);
                commit.commit(List.of(restored.message()));
            }
            table.snapshotManager().invalidateCache();
            var current = table.snapshotManager().latestSnapshot();
            assertThat(current.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
            assertThat(current.id()).isNotEqualTo(parent.id());

            var selected = PaimonManifestClosure.inspectCompactionSelection(table, current, io, budget, () -> {});
            var delta = PaimonCompactionDelta.inspect(parent, original, current, selected, List.of(restored.effect()), () -> {});
            assertThat(delta.removed()).hasSize(3);
            assertThat(delta.produced()).hasSize(1);
            assertThat(delta.rows()).isEqualTo(3);
            assertThat(delta.inputBytes()).isEqualTo(delta.removed().stream()
                    .mapToLong(PaimonManifestClosure.DataFile::bytes).sum());
            assertThat(delta.outputBytes()).isEqualTo(delta.produced().get(0).bytes());
            assertThat(delta.produced().get(0).alignedObjects()).extracting(CatalogObjectMembership.Required::uri)
                    .anyMatch(path -> path.endsWith(".index"));
            var sdkLive = new HashSet<String>();
            var sdkObjects = new HashSet<String>();
            for (var split : table.newSnapshotReader().withSnapshot(current).read().dataSplits()) {
                var pathFactory = table.store().pathFactory()
                        .createDataFilePathFactory(split.partition(), split.bucket());
                for (var file : split.dataFiles()) {
                    sdkLive.add(pathFactory.toPath(file).toString());
                    file.collectFiles(pathFactory).forEach(member -> sdkObjects.add(member.toString()));
                }
            }
            assertThat(selected.dataFiles().keySet()).containsExactlyInAnyOrderElementsOf(sdkLive);
            assertThat(selected.dataFiles()).hasSize(1);
            assertThat(selected.dataFiles().keySet()).doesNotContainAnyElementsOf(original.dataFiles().keySet());
            assertThat(sdkObjects).anyMatch(path -> path.endsWith(".index"));
            assertThat(selected.objects()).extracting(CatalogObjectMembership.Required::uri)
                    .containsAll(sdkObjects).doesNotContainAnyElementsOf(original.dataFiles().keySet())
                    .doesNotHaveDuplicates();
            for (var member : selected.objects()) {
                if (member.expectedBytes() >= 0) {
                    assertThat(Files.size(java.nio.file.Path.of(member.uri()))).isEqualTo(member.expectedBytes());
                }
            }
            assertThat(PaimonManifestClosure.inspectAppendSelection(table, parent, io, budget)).isEqualTo(original);
            var head = new PaimonSnapshotCommitPolicy.Head(UUID.randomUUID(), "main", "s3://bucket/root/events",
                    "compaction-fixture", UUID.randomUUID(), parent.id());
            PaimonAcceptedRequest compacted;
            try (var retained = PaimonSharedObjectFileIOTest.compactionInput(table, current, io, head, budget)) {
                var sealed = PaimonSnapshotCommitPolicy.compactionMembership(head,
                        PaimonTableIdentity.schemaFingerprint(table.schema()), current, retained, budget, () -> {});
                assertThat(sealed.dataFiles()).hasSize(1);
                assertThat(sealed.receipts()).hasSize(selected.objects().size())
                        .allMatch(receipt -> receipt.uri().startsWith(head.tableRoot() + "/"));
                assertThat(sealed.dataFiles().values().iterator().next().alignedObjects())
                        .extracting(CatalogObjectMembership.Required::uri).anyMatch(path -> path.endsWith(".index"));
                var digest = CatalogObjectMembership.retained(head.scope(), sealed.receipts().iterator())
                        .digest(head.scope());
                assertThat(PaimonSnapshotCommitPolicy.properties(head, sealed.membership())).containsValue(digest);
                // Real SDK bytes and exact immutable fixture receipts, not a catalog acceptance grant.
                compacted = acceptedFixture(head, parent, current, sealed, PaimonAcceptedRequestKind.COMPACT,
                        PaimonTableIdentity.schemaFingerprint(table.schema()), false);
                var acceptedHead = PaimonCatalogAppendSession.head(compacted.accepted().root(),
                        compacted.accepted().revision(), compacted.accepted().snapshot());
                var loader = PaimonOriginalAppendParent.from(acceptedHead, compacted.accepted().root(),
                        compacted.accepted().root().schemaFingerprint(), Optional.of(compacted));
                assertThat(loader.compactionHistory()).isTrue();
                assertThat(loader.snapshotUuid()).isEqualTo(current.uuid());
                var input = new PaimonCatalogAppendSession.AcceptedInput(acceptedHead, loader, retained);
                var bound = PaimonRetainedSchema.open(acceptedHead, compacted.accepted().root().schemaFingerprint(),
                        loader.load().orElseThrow(), retained, budget);
                var reopened = PaimonCatalogAppendSession.requireAcceptedClosure(
                        compacted, input, loader.load().orElseThrow(), bound);
                assertThat(reopened.receipts()).containsExactlyElementsOf(sealed.receipts());
                assertThat(readSelectedRows(bound.table(), loader.load().orElseThrow()))
                        .containsExactlyInAnyOrder(10L, 20L, 30L);
            }
            var read = table.newReadBuilder();
            var values = new ArrayList<Long>();
            try (var input = read.newRead().createReader(read.newScan().plan()).toCloseableIterator()) {
                while (input.hasNext()) values.add(input.next().getLong(0));
            }
            assertThat(values).containsExactlyInAnyOrder(10L, 20L, 30L);

            // The next real SDK APPEND carries the accepted compacted base, while its delta is additive.
            String appendOwner = Sha256Digests.sha256Hex("qualified-next-append-fixture");
            try (var writer = table.newWrite(appendOwner); var commit = table.newCommit(appendOwner)) {
                writer.write(GenericRow.of(40L));
                commit.withOperation(Snapshot.Operation.WRITE);
                commit.commit(writer.prepareCommit());
            }
            table.snapshotManager().invalidateCache();
            var next = table.snapshotManager().latestSnapshot();
            assertThat(next.commitKind()).isEqualTo(Snapshot.CommitKind.APPEND);
            var nextHead = PaimonCatalogAppendSession.head(compacted.accepted().root(),
                    compacted.accepted().revision(), compacted.accepted().snapshot());
            var originalLoader = PaimonOriginalAppendParent.from(nextHead, compacted.accepted().root(),
                    compacted.accepted().root().schemaFingerprint(), Optional.of(compacted));
            var journal = new CapturedAppend();
            try (var callback = new PaimonPreparedAppendCommit(new PaimonPreparedAppendCommit.Plan(
                    nextHead, originalLoader.snapshotUuid(), compacted.accepted().root().schemaFingerprint(),
                    appendOwner, budget, originalLoader.compactionHistory()),
                    sdk -> PaimonSharedObjectFileIOTest.appendCompactedInput(table, sdk, io, nextHead, budget),
                    journal, new org.apache.paimon.catalog.SnapshotCommit() {
                        @Override public boolean commit(String base, Snapshot sdk, String branch,
                                List<org.apache.paimon.partition.PartitionStatistics> statistics) {
                            assertThat(base).isEqualTo(current.uuid());
                            assertThat(branch).isEqualTo("main");
                            assertThat(sdk.uuid()).isEqualTo(next.uuid());
                            assertThat(PaimonSnapshotCommitPolicy.markedCompactionHistory(sdk)).isTrue();
                            return true; // fixture transport only; V252 does not accept a COMPACT parent.
                        }

                        @Override public void close() {}
                    })) {
                assertThat(callback.commit(current.uuid(), next, "main", List.of())).isTrue();
                assertThat(callback.retryPrepared()).isTrue();
            }
            var proposal = journal.restore().orElseThrow();
            var accepted = new PaimonAcceptedRequest(new PaimonRetainedPublication(compacted.accepted().root(),
                    UUID.randomUUID(), next.id(), proposal.fingerprint(), proposal.requestDigest(),
                    proposal.membershipDigest(), journal.receipts.size()), proposal, PaimonAcceptedRequestKind.APPEND);
            try (var exact = PaimonSharedObjectFileIOTest.appendCompactedInput(table, next, io, nextHead, budget)) {
                var acceptedHead = PaimonCatalogAppendSession.head(accepted.accepted().root(),
                        accepted.accepted().revision(), accepted.accepted().snapshot());
                var loader = PaimonOriginalAppendParent.from(acceptedHead, accepted.accepted().root(),
                        accepted.accepted().root().schemaFingerprint(), Optional.of(accepted));
                assertThat(loader.compactionHistory()).isTrue();
                var reopenedInput = new PaimonCatalogAppendSession.AcceptedInput(acceptedHead, loader, exact);
                var bound = PaimonRetainedSchema.open(acceptedHead, accepted.accepted().root().schemaFingerprint(),
                        loader.load().orElseThrow(), exact, budget);
                var reopened = PaimonCatalogAppendSession.requireAcceptedClosure(
                        accepted, reopenedInput, loader.load().orElseThrow(), bound);
                assertThat(reopened.receipts()).containsExactlyElementsOf(journal.receipts);
                assertThat(reopened.dataFiles()).hasSize(2);
                assertThat(readSelectedRows(bound.table(), loader.load().orElseThrow()))
                        .containsExactlyInAnyOrder(10L, 20L, 30L, 40L);
            }
        }
    }

    private static List<Long> readSelectedRows(FileStoreTable table, Snapshot snapshot) throws Exception {
        var values = new ArrayList<Long>();
        for (var split : table.newSnapshotReader().withSnapshot(snapshot).read().dataSplits()) {
            try (var rows = table.newReadBuilder().newRead().createReader(split).toCloseableIterator()) {
                while (rows.hasNext()) values.add(rows.next().getLong(0));
            }
        }
        return values;
    }

    private static final class CapturedAppend implements PaimonAppendAuthority.Preparations {
        private PaimonCatalogProposal proposal;
        private List<CatalogObjectMembership.Receipt> receipts;

        @Override public Optional<PaimonCatalogProposal> restore() { return Optional.ofNullable(proposal); }

        @Override public void retain(PaimonCatalogProposal candidate, List<CatalogObjectMembership.Receipt> members) {
            assertThat(proposal).isNull();
            proposal = candidate;
            receipts = List.copyOf(members);
        }
    }

    private static PaimonAcceptedRequest acceptedFixture(PaimonSnapshotCommitPolicy.Head parent,
            Snapshot original, Snapshot sdk, PaimonSnapshotCommitPolicy.VerifiedSelection selection,
            PaimonAcceptedRequestKind kind, String schema, boolean compactHistory) throws Exception {
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "installed", 1),
                "tenant", parent.tableId(), parent.branch(), "db", "events", parent.scope(), sdk.schemaId(), schema);
        var marked = PaimonSnapshotCommitPolicy.mark(sdk,
                PaimonSnapshotCommitPolicy.properties(parent, selection.membership(), compactHistory));
        var request = new org.apache.paimon.rest.requests.CommitTableRequest(parent.tableId().toString(),
                original.uuid(), marked, List.of());
        var digest = PaimonSnapshotCommitPolicy.requestDigest(request);
        byte[] wire = org.apache.paimon.utils.JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.writer()
                .with(org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
                .writeValueAsBytes(request);
        var membership = CatalogObjectMembership.retained(parent.scope(), selection.receipts().iterator())
                .digest(parent.scope());
        var proposal = new PaimonCatalogProposal(parent.tableId(), parent.branch(), parent.scope(),
                parent.revision(), parent.snapshotId(), sdk.commitUser(), digest, wire, membership);
        var accepted = new PaimonRetainedPublication(root, UUID.randomUUID(), sdk.id(), sdk.commitUser(),
                digest, membership, selection.receipts().size());
        return new PaimonAcceptedRequest(accepted, proposal, kind);
    }

    @Test
    void partialSdkCompactionConservesTheRewrittenLayoutAndLeavesAnotherPartitionUnchanged() throws Exception {
        var io = new LocalFileIO();
        var budget = new PaimonManifestClosure.Budget(16_000_000, 100, 2_000, 2_000, 200_000);
        try (var catalog = new FileSystemCatalog(io, new Path(directory.resolve("partitioned").toString()))) {
            catalog.createDatabase("db", true);
            var id = Identifier.create("db", "events");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("region", DataTypes.STRING()).partitionKeys("region")
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("manifest.merge-min-count", "1000")
                    .option("file-index.bloom-filter.columns", "id")
                    .option("file-index.in-manifest-threshold", "0 b").build(), false);
            var table = (FileStoreTable) catalog.getTable(id);
            append(table, GenericRow.of(10L, BinaryString.fromString("east")));
            append(table, GenericRow.of(20L, BinaryString.fromString("east")));
            append(table, GenericRow.of(30L, BinaryString.fromString("west")));
            var parent = table.snapshotManager().latestSnapshot();
            var original = PaimonManifestClosure.inspectAppendSelection(table, parent, io, budget);
            var east = table.newReadBuilder().newScan().plan().splits().stream().map(DataSplit.class::cast)
                    .filter(split -> split.partition().getString(0).toString().equals("east")).toList();
            var partition = east.get(0).partition().copy();
            var files = east.stream().flatMap(split -> split.dataFiles().stream()).toList();
            assertThat(files).hasSize(2);
            var originalGroup = original.dataFiles().values().stream()
                    .filter(file -> file.partition().equals(partition)).toList();
            PaimonCompactionStageMessage.requireOriginalInputs(
                    table, parent, originalGroup, partition, 0, -1, files);
            assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(parent.id());
            String owner = table.coreOptions().createCommitUser();
            PaimonCompactionStageMessage.Encoded staged;
            try (var spill = new IOManagerImpl(directory.resolve("partitioned-spill").toString());
                 var writer = table.newWrite(owner);
                 var commit = table.newCommit(owner)) {
                writer.withIOManager(spill);
                var task = new AppendCompactTask(partition, files);
                var message = task.doCompact(table, (BaseAppendFileStoreWrite) writer.getWrite());
                staged = PaimonCompactionStageMessage.encode(table, parent, originalGroup, message);
                assertThat(staged.removed()).hasSize(2).allMatch(file -> file.partition().equals(partition));
                assertThat(staged.produced()).hasSize(1).allMatch(file -> file.partition().equals(partition));
                var exactPartition = staged.removed().get(0);
                assertThat(exactPartition.partition()).isEqualTo(partition).isNotSameAs(partition);
                assertThat(exactPartition.partition()).isNotSameAs(exactPartition.partition());
                commit.commit(List.of(message));
            }
            table.snapshotManager().invalidateCache();
            var current = table.snapshotManager().latestSnapshot();
            var selected = PaimonManifestClosure.inspectCompactionSelection(table, current, io, budget, () -> {});
            var delta = PaimonCompactionDelta.inspect(parent, original, current, selected, List.of(staged.effect()), () -> {});
            assertThat(delta.removed()).hasSize(2).allMatch(file -> file.partition().equals(partition));
            assertThat(delta.produced()).hasSize(1).allMatch(file -> file.partition().equals(partition));
            assertThat(delta.rows()).isEqualTo(2);
            var untouched = original.dataFiles().values().stream()
                    .filter(file -> !file.partition().equals(partition)).findFirst().orElseThrow();
            assertThat(selected.dataFiles().get(untouched.uri())).isEqualTo(untouched);
            assertThat(delta.removed()).noneMatch(file -> file.uri().equals(untouched.uri()));
            assertThat(untouched.alignedObjects()).extracting(CatalogObjectMembership.Required::uri)
                    .anyMatch(path -> path.endsWith(".index"));
            assertThat(selected.objects()).containsAll(untouched.alignedObjects());
        }
    }

    @Test
    void sdkRewritesASecondPartitionFromAnExistingCompactedParent() throws Exception {
        var io = new LocalFileIO();
        var warehouse = new Path(directory.resolve("consecutive-compact").toString());
        var id = Identifier.create("db", "events");
        var budget = new PaimonManifestClosure.Budget(16_000_000, 100, 2_000, 2_000, 200_000);
        try (var catalog = new FileSystemCatalog(io, warehouse)) {
            catalog.createDatabase("db", true);
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("region", DataTypes.STRING()).partitionKeys("region")
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("manifest.merge-min-count", "1000")
                    .option("file-index.bloom-filter.columns", "id")
                    .option("file-index.in-manifest-threshold", "0 b").build(), false);
            var table = (FileStoreTable) catalog.getTable(id);
            for (long value : List.of(10L, 20L)) {
                for (String region : List.of("east", "west")) {
                    append(table, GenericRow.of(value, BinaryString.fromString(region)));
                }
            }
            for (String region : List.of("east", "west")) {
                table.snapshotManager().invalidateCache();
                var parent = table.snapshotManager().latestSnapshot();
                boolean first = region.equals("east");
                assertThat(parent.commitKind()).isEqualTo(first ? Snapshot.CommitKind.APPEND : Snapshot.CommitKind.COMPACT);
                var original = first
                        ? PaimonManifestClosure.inspectAppendSelection(table, parent, io, budget)
                        : PaimonManifestClosure.inspectCompactionSelection(table, parent, io, budget, () -> {});
                var group = original.dataFiles().values().stream()
                        .filter(file -> file.partition().getString(0).toString().equals(region)).toList();
                var files = table.newSnapshotReader().withSnapshot(parent).read().dataSplits().stream()
                        .filter(split -> split.partition().getString(0).toString().equals(region))
                        .flatMap(split -> split.dataFiles().stream()).toList();
                assertThat(group).hasSize(2);
                String owner = table.coreOptions().createCommitUser();
                PaimonCompactionStageMessage.Encoded encoded;
                try (var stage = new PaimonAppendCompactionStage(table, parent, group, group.get(0).partition(),
                        files, owner, directory.resolve("consecutive-spill-" + region),
                        new PaimonCompactionGroupBudget(16, 8L * 1024 * 1024, 8, 8L * 1024 * 1024))) {
                    encoded = stage.execute(() -> {}).message();
                }
                try (var commit = table.newCommit(owner)) {
                    commit.commit(List.of(PaimonCommitMessageCodec.decode(encoded.wire())));
                }
                table.snapshotManager().invalidateCache();
                var current = table.snapshotManager().latestSnapshot();
                assertThat(current.id()).isEqualTo(parent.id() + 1);
                var selected = PaimonManifestClosure.inspectCompactionSelection(table, current, io, budget, () -> {});
                var restored = PaimonCompactionStageMessage.decode(table, parent, group, encoded.wire());
                var delta = PaimonCompactionDelta.inspect(parent, original, current, selected, List.of(restored.effect()), () -> {});
                assertThat(delta.removed()).hasSize(2).allMatch(f -> f.partition().getString(0).toString().equals(region));
                assertThat(delta.produced()).hasSize(1);
                assertThat(delta.rows()).isEqualTo(2);
                assertThat(selected.dataFiles()).hasSize(first ? 3 : 2);
            }
            var reader = table.newReadBuilder();
            var rows = new ArrayList<String>();
            try (var input = reader.newRead().createReader(reader.newScan().plan()).toCloseableIterator()) {
                while (input.hasNext()) {
                    var row = input.next();
                    rows.add(row.getString(1) + ":" + row.getLong(0));
                }
            }
            assertThat(rows).containsExactlyInAnyOrder("east:10", "east:20", "west:10", "west:20");
        }
    }

    @Test
    void reopenedSnapshotReconcilesBothRecoveredSdkGroupsRegardlessOfArrivalOrder() throws Exception {
        var io = new LocalFileIO();
        var warehouse = new Path(directory.resolve("restart").toString());
        var id = Identifier.create("db", "events");
        var budget = new PaimonManifestClosure.Budget(16_000_000, 100, 2_000, 2_000, 200_000);
        try (var catalog = new FileSystemCatalog(io, warehouse)) {
            catalog.createDatabase("db", true);
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("region", DataTypes.STRING()).partitionKeys("region")
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("manifest.merge-min-count", "1000").build(), false);
            var table = (FileStoreTable) catalog.getTable(id);
            for (long value : List.of(10L, 20L)) {
                for (String region : List.of("east", "west")) {
                    append(table, GenericRow.of(value, BinaryString.fromString(region)));
                }
            }
            var parent = table.snapshotManager().latestSnapshot();
            var original = PaimonManifestClosure.inspectAppendSelection(table, parent, io, budget);
            var splits = table.newSnapshotReader().withSnapshot(parent).read().dataSplits();
            var owner = table.coreOptions().createCommitUser();
            var wires = new ArrayList<byte[]>();
            var groups = new ArrayList<List<PaimonManifestClosure.DataFile>>();
            for (String region : List.of("east", "west")) {
                var files = splits.stream().filter(part -> part.partition().getString(0).toString().equals(region))
                        .flatMap(part -> part.dataFiles().stream()).toList();
                var group = original.dataFiles().values().stream()
                        .filter(file -> file.partition().getString(0).toString().equals(region)).toList();
                try (var stage = new PaimonAppendCompactionStage(table, parent, group, group.get(0).partition(),
                        files, owner, directory.resolve("spill-" + region),
                        new PaimonCompactionGroupBudget(16, 8L * 1024 * 1024, 8, 8L * 1024 * 1024))) {
                    wires.add(stage.execute(() -> {}).message().wire());
                }
                groups.add(group);
            }
            assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(parent.id());
            try (var commit = table.newCommit(owner)) {
                commit.commit(List.of(PaimonCommitMessageCodec.decode(wires.get(0)),
                        PaimonCommitMessageCodec.decode(wires.get(1))));
            }
            try (var reopened = new FileSystemCatalog(io, warehouse)) {
                var fresh = (FileStoreTable) reopened.getTable(id);
                var current = fresh.snapshotManager().latestSnapshot();
                var selected = PaimonManifestClosure.inspectCompactionSelection(fresh, current, io, budget, () -> {});
                var recovered = List.of(PaimonCompactionStageMessage.decode(fresh, parent, groups.get(1), wires.get(1)),
                        PaimonCompactionStageMessage.decode(fresh, parent, groups.get(0), wires.get(0)));
                var delta = PaimonCompactionDelta.inspect(parent, original, current, selected,
                        recovered.stream().map(PaimonCompactionStageMessage.Verified::effect).toList(), () -> {});
                assertThat(current.id()).isEqualTo(parent.id() + 1);
                assertThat(delta.removed()).hasSize(4);
                assertThat(delta.produced()).hasSize(2);
                assertThat(delta.rows()).isEqualTo(4);
                var builder = fresh.newReadBuilder();
                var rows = new ArrayList<String>();
                try (var input = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
                    while (input.hasNext()) {
                        var row = input.next();
                        rows.add(row.getString(1) + ":" + row.getLong(0));
                    }
                }
                assertThat(rows).containsExactlyInAnyOrder("east:10", "east:20", "west:10", "west:20");
            }
        }
    }

    @Test
    void stagedPagesReopenOriginalSdkEffectsBeforeAnyPublication() throws Exception {
        var io = new LocalFileIO();
        var warehouse = new Path(directory.resolve("page-restart").toString());
        var id = Identifier.create("db", "events");
        try (var catalog = new FileSystemCatalog(io, warehouse)) {
            catalog.createDatabase("db", true);
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("region", DataTypes.STRING()).partitionKeys("region")
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("compaction.min.file-num", "2")
                    .option("manifest.merge-min-count", "1000")
                    .option("file-index.bloom-filter.columns", "id")
                    .option("file-index.in-manifest-threshold", "0 b").build(), false);
            var table = (FileStoreTable) catalog.getTable(id);
            for (long value : List.of(10L, 20L)) {
                for (String region : List.of("east", "west")) {
                    append(table, GenericRow.of(value, BinaryString.fromString(region)));
                }
            }
            var parent = table.snapshotManager().latestSnapshot();
            var identity = new TableIdentity("PAIMON", table.uuid(), table.location().toString(),
                    PaimonTableIdentity.schemaFingerprint(table.schema()));
            var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1,
                    PaimonReadBinder.version(table, parent).token());
            var physicalBudget = new PaimonCompactionGroupBudget(16, 16_000_000, 8, 16_000_000);
            var planBudget = new CompactionPlan.Budget(1, 1_000_000, 16, 16_000_000,
                    1_000_000_000L, 8, 16_000_000);
            var maintenance = new PaimonCompactionMaintenance(() -> table, physicalBudget,
                    () -> directory.resolve("page-spill"), () -> {});
            var plan = maintenance.plan(run, identity, planBudget, () -> {});
            var cursor = CompactionPlanPage.Cursor.start(plan);
            var pages = new ArrayList<CompactionPlanPage>();
            var attempts = new ArrayList<CompactionStage.Attempt>();
            var receipts = new ArrayList<CompactionStage.Receipt>();
            while (true) {
                var page = maintenance.nextPage(cursor, () -> {});
                assertThat(page.groups()).hasSize(1);
                var attempt = new CompactionStage.Attempt(plan, page.groups().get(0), UUID.randomUUID());
                pages.add(page);
                attempts.add(attempt);
                receipts.add(maintenance.stage(attempt, () -> {}));
                if (page.next().isEmpty()) break;
                cursor = page.next().orElseThrow();
            }
            assertThat(pages).hasSize(2);
            assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(parent.id());
            // Reopen the official SDK table and validate the exact original page and message,
            // without committing, deleting, or replacing any of the original snapshots.
            try (var reopened = new FileSystemCatalog(io, warehouse)) {
                var fresh = (FileStoreTable) reopened.getTable(id);
                var recovery = new PaimonCompactionMaintenance(() -> fresh, physicalBudget,
                        () -> directory.resolve("no-recovery-spill"), () -> {});
                var regions = new HashSet<String>();
                for (int i = 0; i < pages.size(); i++) {
                    var restored = recovery.verifyStagedPage(pages.get(i), List.of(attempts.get(i)),
                            List.of(receipts.get(i)), () -> {});
                    assertThat(restored).hasSize(1);
                    var message = restored.get(0);
                    byte[] wire = java.util.Base64.getDecoder().decode(receipts.get(i).receiptReference());
                    assertCanonicalMessage(message, wire);
                    assertThat(message.effect().removed()).hasSize(2);
                    assertThat(message.effect().produced()).hasSize(1);
                    var input = observeLocalObjects(message.effect().removed());
                    assertThat(input.physicalObjects()).isEqualTo(4);
                    assertThat(input.bytes()).isGreaterThan(message.effect().removed().stream()
                            .mapToLong(PaimonManifestClosure.DataFile::bytes).sum());
                    assertThat(pages.get(i).groups().get(0).inputBytes()).isEqualTo(input.bytes());
                    regions.add(message.effect().produced().get(0).partition().getString(0).toString());
                    assertThat(observeLocalObjects(message.effect().produced()).bytes())
                            .isEqualTo(receipts.get(i).outputBytes());
                    assertThat(message.effect().produced().get(0).alignedObjects()).hasSizeGreaterThan(1);
                }
                assertThat(regions).containsExactlyInAnyOrder("east", "west");
                assertThat(fresh.snapshotManager().latestSnapshot().id()).isEqualTo(parent.id());
                assertThat(Files.exists(directory.resolve("no-recovery-spill"))).isFalse();
            }
        }
    }

    private static void assertCanonicalMessage(PaimonCompactionStageMessage.Verified message, byte[] wire)
            throws IOException {
        assertThat(message.wireBytes()).isEqualTo(wire.length);
        assertThat(PaimonCommitMessageCodec.encode(message.message())).isEqualTo(wire);
    }

    private static PaimonCompactionGroupBudget.Inventory observeLocalObjects(
            List<PaimonManifestClosure.DataFile> files) throws Exception {
        int count = 0;
        long bytes = 0;
        for (var file : files) {
            for (var object : file.alignedObjects()) {
                count++;
                bytes = Math.addExact(bytes, Files.size(java.nio.file.Path.of(object.uri())));
            }
        }
        return new PaimonCompactionGroupBudget.Inventory(count, bytes);
    }

    private static void append(FileStoreTable table, long value) throws Exception {
        append(table, GenericRow.of(value));
    }

    private static void append(FileStoreTable table, GenericRow row) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.write(row);
            commit.withOperation(Snapshot.Operation.WRITE);
            commit.commit(writer.prepareCommit());
        }
    }
}

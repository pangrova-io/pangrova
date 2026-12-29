package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.junit.jupiter.api.Test;
import org.pangrova.testfixtures.tableformat.PaimonCommitFixture;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.PaimonAppendSelection;
import org.pangrova.protocol.catalog.PaimonTaskReadAccess;
import org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonIssuedWrite;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real Paimon SDK output drafting, with the original immutable bucket slots resolved before writing. */
class PaimonFixedAppendDraftTest {
    @TempDir java.nio.file.Path directory;

    @Test
    void sdkWritesBothPreallocatedBucketsAndPreservesRows() throws Exception {
        var declared = Schema.newBuilder().column("id", DataTypes.BIGINT()).column("amount", DataTypes.BIGINT())
                .option("bucket", "2").option("bucket-key", "id").option("file.format", "parquet").build();
        var schema = TableSchema.create(0, declared);
        String fingerprint = PaimonTableIdentity.schemaFingerprint(schema);
        var provider = new PaimonSharedObjectFileIOTest.Owner(StorageType.S3, true);
        String tableRoot = "s3://bucket/warehouse/root";
        var location = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                org.pangrova.protocol.source.ExactSourceReadContract.PAIMON_REVISION_PROFILE,
                StorageType.S3, tableRoot, "https://storage.example", "region",
                java.util.Map.of("access-key-id", "fixture", "secret-access-key", "secret"),
                java.util.Map.of("path-style-access", "false"));
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "installed", 1),
                "tenant", UUID.randomUUID(), "main", "db", "events",
                new CatalogObjectMembership.Scope(location.revisionScopeSha256(), tableRoot), schema.id(), fingerprint);
        var identity = new PaimonIssuedWrite(seal(), root, UUID.randomUUID(), -1, "b".repeat(64),
                "data-pg-00000000-0000-0000-0000-000000000006-");
        var json = JsonSerdeUtil.toJson(schema);
        String schemaUri = new org.apache.paimon.schema.FileSystemSchemaManager(null, new Path(tableRoot), "main")
                .toSchemaPath(0).toString();
        var seed = new PaimonInitialSchema(fingerprint, schemaUri, json, Sha256Digests.sha256Hex(json));
        var slots = PaimonAppendOutputSlots.fixed(identity, seed, 2);
        assertThat(slots.slots()).hasSize(4);
        assertThat(PaimonAppendOutputSlots.fixed(identity, seed, 2).fingerprint()).isEqualTo(slots.fingerprint());
        var head = PaimonCatalogAppendSession.head(root, identity.parentRevision(), 0);
        var parent = PaimonOriginalAppendParent.from(head, root, fingerprint, Optional.empty());
        var temp = Files.createDirectories(directory.resolve("spool"));
        var rows = new ArrayList<InternalRow>();
        for (long i = 0; i < 16; i++) {
            rows.add(GenericRow.of(i, i * 7));
        }
        try (var draft = new PaimonIssuedDraft(slots, seed, null, Set.of(), temp, 16_000_000, 32_000_000)) {
            var prepared = PaimonFixedAppendDraftSession.stage(slots, seed, draft,
                    parent, rows.iterator(), () -> {});
            assertThat(prepared).extracting(PaimonFixedAppendMessages.Prepared::bucket)
                    .containsExactlyInAnyOrder(0, 1);
            assertThat(prepared.stream().flatMap(p -> p.outputs().stream()).toList()).hasSize(2);
            var selection = new PaimonAppendSelection(root, identity.parentRevision(), 0, seed, Optional.empty());
            requireRetainedOwner(selection);
            var admission = new OriginalSdkWriteAdmission.PaimonFixed(slots.fixedOutputs(), selection);
            byte[] wire = new PaimonFixedAppendSubmission(admission, prepared).submit(
                    exactAuthorityFixture(admission), location, provider);
            var receipt = PaimonFixedWorkerWriteReceipt.decode(wire);
            receipt.requireAllocation(admission.allocation());
            assertThat(provider.store.reservedPuts).isEqualTo(2);
            for (var bucket : receipt.results()) {
                PaimonFixedAppendMessages.decode(bucket, 2, 0, 0, tableRoot);
                for (var output : bucket.outputs()) {
                    var exact = output.object();
                    assertThat(Sha256Digests.sha256Hex(provider.store.versions.get(exact.revision().versionId())))
                            .isEqualTo(exact.sha256());
                }
            }
            var reader = new PaimonSharedObjectFileIOTest.Owner(StorageType.S3, provider.store);
            PaimonAppendReadback.verify(admission.allocation(), wire, location, () -> reader, () -> {});
            assertThat(reader.closes()).isOne();
            var first = receipt.results().get(0).outputs().get(0).object().revision();
            provider.store.versions.get(first.versionId())[0] ^= 1;
            var corrupt = new PaimonSharedObjectFileIOTest.Owner(StorageType.S3, provider.store);
            assertThatThrownBy(() -> PaimonAppendReadback.verify(admission.allocation(), wire, location,
                    () -> corrupt, () -> {})).isInstanceOf(java.io.IOException.class)
                    .hasMessageContaining("Reserved object bytes differ");
            assertThat(corrupt.closes()).isOne();
            assertThat(provider.store.reservedPuts).isEqualTo(2);
            commitFixture(declared, prepared);
        }
        try (var remaining = Files.list(temp)) {
            assertThat(remaining).isEmpty();
        }
    }

    @Test
    void primaryKeySingleWriterUsesOfficialDefaultSequenceAndSeparateLogicalEffect() throws Exception {
        verifyPrimaryKeyDraft(Map.of(), true);
    }

    @Test
    void writeOnlyMowHasRealLevelZeroEffectsButNoVisibleRowsBeforeCompaction() throws Exception {
        verifyPrimaryKeyDraft(Map.of("deletion-vectors.enabled", "true",
                "deletion-vectors.merge-on-read", "false", "write-only", "true",
                org.apache.paimon.CoreOptions.INDEX_FILE_IN_DATA_FILE_DIR.key(), "false"), false);
    }

    @Test
    void lookupAppendRetainsTheSdkLevelZeroInventoryAndExposesTheMergedKeys() throws Exception {
        verifyPrimaryKeyDraft(Map.of("deletion-vectors.enabled", "true",
                "deletion-vectors.merge-on-read", "true", "write-only", "true", "changelog-producer", "lookup",
                org.apache.paimon.CoreOptions.INDEX_FILE_IN_DATA_FILE_DIR.key(), "false"), true);
    }

    private void verifyPrimaryKeyDraft(Map<String, String> options, boolean visible) throws Exception {
        var columns = Schema.newBuilder().column("id", DataTypes.BIGINT()).column("amount", DataTypes.BIGINT())
                .primaryKey("id").option("bucket", "2").option("file.format", "parquet");
        options.forEach(columns::option);
        var declared = columns.build();
        var schema = TableSchema.create(0, declared);
        String fingerprint = PaimonTableIdentity.schemaFingerprint(schema);
        String tableRoot = "s3://bucket/warehouse/primary-key";
        var location = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                org.pangrova.protocol.source.ExactSourceReadContract.PAIMON_REVISION_PROFILE,
                StorageType.S3, tableRoot, "https://storage.example", "region",
                java.util.Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                java.util.Map.of("path-style-access", "false"));
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "installed", 1),
                "tenant", UUID.randomUUID(), "main", "db", "primary",
                new CatalogObjectMembership.Scope(location.revisionScopeSha256(), tableRoot), 0, fingerprint);
        var identity = new PaimonIssuedWrite(seal(), root, UUID.randomUUID(), -1, "b".repeat(64),
                "data-pg-00000000-0000-0000-0000-000000000006-");
        var json = JsonSerdeUtil.toJson(schema);
        String schemaUri = new org.apache.paimon.schema.FileSystemSchemaManager(null, new Path(tableRoot), "main")
                .toSchemaPath(0).toString();
        var seed = new PaimonInitialSchema(fingerprint, schemaUri, json, Sha256Digests.sha256Hex(json));
        var slots = PaimonAppendOutputSlots.fixed(identity, seed, 2);
        assertThat(slots.fixedOutputs().requiresExclusiveWriter()).isTrue();
        var head = PaimonCatalogAppendSession.head(root, identity.parentRevision(), 0);
        var parent = PaimonOriginalAppendParent.from(head, root, fingerprint, Optional.empty());
        var temp = Files.createDirectories(directory.resolve("primary-spool"));
        var rows = new ArrayList<InternalRow>();
        var expected = new java.util.HashMap<Long, Long>();
        for (long wave = 0; wave < 3; wave++) {
            for (long i = 0; i < 16; i++) {
                long value = i * 7 + wave;
                rows.add(GenericRow.of(i, value));
                expected.put(i, value);
            }
        }
        rows.add(GenericRow.of(4L, (Object) null));
        expected.put(4L, null);
        var provider = new PaimonSharedObjectFileIOTest.Owner(StorageType.S3, true);
        try (var draft = new PaimonIssuedDraft(slots, seed, null, Set.of(), temp, 16_000_000, 32_000_000)) {
            var prepared = PaimonFixedAppendDraftSession.stage(slots, seed, draft, parent, rows.iterator(), () -> {});
            var effects = prepared.stream().map(PaimonFixedAppendMessages.Prepared::primaryKeyEffect).toList();
            assertThat(effects.stream().mapToLong(PaimonFixedWorkerWriteReceipt.PrimaryKeyEffect::inputRows).sum())
                    .isEqualTo(rows.size());
            assertThat(effects.stream().mapToLong(PaimonFixedWorkerWriteReceipt.PrimaryKeyEffect::logicalRows).sum())
                    .isEqualTo(expected.size());
            var selection = new PaimonAppendSelection(root, identity.parentRevision(), 0, seed, Optional.empty());
            var admission = new OriginalSdkWriteAdmission.PaimonFixed(slots.fixedOutputs(), selection);
            var wire = new PaimonFixedAppendSubmission(admission, prepared).submit(
                    exactAuthorityFixture(admission), location, provider);
            var receipt = PaimonFixedWorkerWriteReceipt.decode(wire);
            receipt.requireAllocation(admission.allocation());
            assertThat(receipt.mode()).isEqualTo(admission.allocation().mode());
            assertThat(receipt.results()).extracting(PaimonFixedWorkerWriteReceipt.Bucket::primaryKeyEffect)
                    .containsExactlyElementsOf(effects);
            try (var catalog = new FileSystemCatalog(new LocalFileIO(),
                    new Path(directory.resolve("primary-oracle").toString()))) {
                catalog.createDatabase("db", true);
                var id = Identifier.create("db", "events");
                catalog.createTable(id, declared, false);
                var table = (FileStoreTable) catalog.getTable(id);
                var messages = installDrafts(table, prepared);
                try (var commit = table.newCommit("primary-draft-fixture")) {
                    commit.withOperation(org.apache.paimon.Snapshot.Operation.WRITE);
                    commit.commit(messages);
                }
                var actual = new java.util.HashMap<Long, Long>();
                var builder = table.newReadBuilder();
                try (var it = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
                    while (it.hasNext()) {
                        var row = it.next();
                        actual.put(row.getLong(0), row.isNullAt(1) ? null : row.getLong(1));
                    }
                }
                assertThat(actual).isEqualTo(visible ? expected : Map.of());
                if (options.containsKey("changelog-producer")) verifyLookupMembership(table);
            }
        }
    }

    private static void verifyLookupMembership(FileStoreTable table) throws Exception {
        var snapshot = table.latestSnapshot().orElseThrow();
        var head = new PaimonSnapshotCommitPolicy.Head(UUID.randomUUID(), "main",
                "s3://bucket/root/events", "original-lookup", UUID.randomUUID(), 0);
        var budget = PaimonManifestClosure.Budget.maximum();
        var original = PaimonManifestClosure.inspectLookupMor(table, snapshot, table.fileIO(), budget, () -> {});
        assertThat(original.changelog()).isEmpty();
        assertThat(original.data().sdkFiles().values()).hasSize(2).allMatch(file -> file.level() == 0);
        var schema = PaimonTableIdentity.schemaFingerprint(table.schema());
        try (var input = PaimonSharedObjectFileIOTest.snapshotInput(table, head, original.data().physical())) {
            var proof = PaimonSnapshotCommitPolicy.appendMembership(head, schema, snapshot, input, budget);
            assertThat(proof.receipts()).hasSize(original.completeObjects().size());
            assertThat(proof.dataFiles()).hasSize(2);
            var bound = PaimonRetainedSchema.open(head, schema, snapshot, input, budget);
            var sequences = PaimonFixedPrimaryKeyWriteEffect.parentSequences(
                    bound.table(), Optional.of(snapshot), input, () -> {});
            assertThat(sequences).containsOnlyKeys(0, 1);
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> PaimonSnapshotCommitPolicy.appendSelection(
                    head, snapshot, bound, input, false, () -> {})).isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static void requireRetainedOwner(PaimonAppendSelection selected) throws Exception {
        var declaration = new org.pangrova.connector.api.metadata.SourceCatalogDeclaration(
                selected.root().deployment(), "paimon",
                java.util.Map.of("warehouse", "s3://bucket/warehouse", "metastore", "pangrova",
                        "native.storage.s3.endpoint", "https://storage.example", "native.storage.s3.region", "region",
                        "native.storage.s3.path-style-access", "false", "native.storage.s3.tls-enabled", "true",
                        "native.storage.s3.access-key", "fixture", "native.storage.s3.secret-key", "secret"),
                Set.of(selected.root().tenant()));
        var format = new PaimonSdkCatalogFormat();
        var wire = org.pangrova.protocol.v2.WriteOutputBinding.parseFrom(format.planOutput(declaration, selected));
        var handle = PaimonWriteLifecycle.boundHandle(wire);
        var catalog = (org.apache.paimon.catalog.Catalog) java.lang.reflect.Proxy.newProxyInstance(
                org.apache.paimon.catalog.Catalog.class.getClassLoader(),
                new Class<?>[] {org.apache.paimon.catalog.Catalog.class},
                (ignored, method, args) -> { throw new AssertionError("Unexpected catalog access: " + method); });
        var metadata = new PaimonMetadata(catalog, "lake", new PaimonSplitRegistry());
        var session = PaimonDeleteFixture.SESSION;
        var fragments = List.<byte[]>of();
        var context = PaimonCommitFixture.context(metadata, session, handle, fragments);
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                metadata.finishDistributedWrite(session, handle, fragments, context))
                .hasMessageContaining("original catalog owner");
        assertThat(metadata.reclaimObservedStaging(session, handle, fragments, context)).isFalse();
    }

    private static PaimonTaskReadAccess exactAuthorityFixture(OriginalSdkWriteAdmission.PaimonFixed expected) {
        return new PaimonTaskReadAccess() {
            @Override public void requireOriginal(OriginalSdkWriteAdmission.Paimon admission) {
                throw new AssertionError("Fixed fixture must use its entire typed output set");
            }
            @Override public void requireOriginal(OriginalSdkWriteAdmission.PaimonFixed admission) {
                assertThat(admission).isEqualTo(expected);
            }
            @Override public PaimonAcceptedRequest taskParent(OriginalSdkWriteAdmission.Paimon admission) {
                throw new AssertionError("Initial fixture has no parent");
            }
            @Override public List<CatalogObjectMembership.Receipt> taskMembers(
                    OriginalSdkWriteAdmission.Paimon admission, long start, int limit) {
                throw new AssertionError("Initial fixture has no parent members");
            }
        };
    }

    @Test
    void existingUnbucketedDraftStillAuthorsItsSingleExactSdkFile() throws Exception {
        var rootPath = "oss://fixture-bucket/wh/db.db/single";
        var schema = TableSchema.create(0, Schema.newBuilder().column("id", DataTypes.BIGINT())
                .option("bucket", "-1").option("file.format", "parquet").build());
        String fingerprint = PaimonTableIdentity.schemaFingerprint(schema);
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "installed", 1),
                "tenant", UUID.randomUUID(), "main", "db", "single",
                new CatalogObjectMembership.Scope("a".repeat(64), rootPath), 0, fingerprint);
        var allocation = new PaimonIssuedWrite(seal(), root, UUID.randomUUID(), -1, "b".repeat(64),
                "data-pg-00000000-0000-0000-0000-000000000006-");
        var json = JsonSerdeUtil.toJson(schema);
        var path = new Path(rootPath);
        String schemaUri = new org.apache.paimon.schema.FileSystemSchemaManager(null, path, "main")
                .toSchemaPath(0).toString();
        var seed = new PaimonInitialSchema(fingerprint, schemaUri, json, Sha256Digests.sha256Hex(json));
        var head = PaimonCatalogAppendSession.head(root, allocation.parentRevision(), 0);
        var parent = PaimonOriginalAppendParent.from(head, root, fingerprint, Optional.empty());
        var temp = Files.createDirectories(directory.resolve("single-spool"));
        try (var draft = new PaimonIssuedDraft(allocation, seed, null, Set.of(), temp, 16_000_000)) {
            var table = org.apache.paimon.table.FileStoreTableFactory.create(draft, path, schema,
                    PaimonCatalogAppendSession.environment(parent, null));
            List<CommitMessage> messages;
            try (var writer = table.newBatchWriteBuilder().newWrite()) {
                writer.write(GenericRow.of(11L));
                writer.write(GenericRow.of(13L));
                messages = writer.prepareCommit();
            }
            var local = draft.completed();
            var slot = draft.completedSlots().get(0);
            assertThat(slot.target().uri()).isEqualTo(allocation.uri());
            var message = PaimonIssuedMessage.rename(messages, local, new Path(allocation.uri()).getName(), 2, 0, 0);
            var decoded = (CommitMessageImpl) PaimonCommitMessageCodec.decode(message);
            assertThat(decoded.newFilesIncrement().newFiles()).hasSize(1);
            assertThat(decoded.newFilesIncrement().newFiles().get(0).rowCount()).isEqualTo(2);
        }
        try (var remaining = Files.list(temp)) {
            assertThat(remaining).isEmpty();
        }
    }

    private void commitFixture(Schema schema, List<PaimonFixedAppendMessages.Prepared> prepared) throws Exception {
        try (var catalog = new FileSystemCatalog(new LocalFileIO(), new Path(directory.resolve("warehouse").toString()))) {
            catalog.createDatabase("db", true);
            var id = Identifier.create("db", "events");
            catalog.createTable(id, schema, false);
            var table = (FileStoreTable) catalog.getTable(id);
            var messages = installDrafts(table, prepared);
            try (var commit = table.newCommit("fixed-draft-fixture")) {
                commit.commit(messages);
            }
            var builder = table.newReadBuilder();
            var actual = new HashSet<Long>();
            try (var it = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
                while (it.hasNext()) {
                    var row = it.next();
                    assertThat(row.getLong(1)).isEqualTo(row.getLong(0) * 7);
                    assertThat(actual.add(row.getLong(0))).isTrue();
                }
            }
            assertThat(actual).hasSize(16);
        }
    }

    private static List<CommitMessage> installDrafts(FileStoreTable table,
            List<PaimonFixedAppendMessages.Prepared> prepared) throws Exception {
        var messages = new ArrayList<CommitMessage>();
        for (var p : prepared) {
            var message = (CommitMessageImpl) PaimonCommitMessageCodec.decode(p.sdkMessage());
            assertThat(message.bucket()).isEqualTo(p.bucket());
            var paths = table.store().pathFactory().createDataFilePathFactory(message.partition(), message.bucket());
            var files = message.newFilesIncrement().newFiles();
            assertThat(files).hasSize(p.outputs().size());
            for (int i = 0; i < files.size(); i++) {
                var output = p.outputs().get(i);
                assertThat(output.target().bucket()).isEqualTo(message.bucket());
                assertThat(files.get(i).fileName()).isEqualTo(new Path(output.target().uri()).getName());
                var target = java.nio.file.Path.of(paths.toPath(files.get(i)).toString());
                Files.createDirectories(target.getParent());
                Files.copy(output.draft().path(), target);
                assertThat(Sha256Digests.sha256Hex(Files.readAllBytes(target))).isEqualTo(output.draft().sha256());
            }
            messages.add(message);
        }
        return messages;
    }

    private static TaskAdmissionSealRequest seal() {
        return TaskAdmissionSealRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(TaskAttemptId.newBuilder().setTaskId("original-task").setQueryOrJobId("original-query")
                        .setPlanEpoch(1).setFencingToken(1L << 32 | 1L).setControlEpoch(1)
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                                .setOwnerIncarnation("test").setFencingToken(1))
                        .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                                .setAdmissionDomainId("00000000-0000-0000-0000-000000000001")
                                .setIncarnationId("00000000-0000-0000-0000-000000000002")))
                .setDeadlineEpochMs(4_102_444_800_000L)
                .setCanonicalRequestChecksum(ProtocolChecksums.sha256(new byte[]{1, 2, 3})).build();
    }
}

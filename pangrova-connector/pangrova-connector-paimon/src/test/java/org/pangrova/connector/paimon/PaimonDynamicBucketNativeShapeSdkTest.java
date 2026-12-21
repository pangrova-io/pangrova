package org.pangrova.connector.paimon;

import org.pangrova.connector.paimon.enums.PaimonRetainedCompactionCohort;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.index.HashBucketAssigner;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.DynamicBucketRowKeyExtractor;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.handle.PaimonSplit;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.connector.paimon.scan.PaimonDataFileExtractor;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.v2.LsmLevelDetail;
import org.pangrova.protocol.v2.PaimonChangelogProducer;
import org.pangrova.protocol.v2.PaimonMergeEngine;
import org.pangrova.protocol.v2.PaimonReadMode;
import org.pangrova.protocol.v2.PhysicalFileReference;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.apache.paimon.index.HashIndexFile.HASH_INDEX;
import static org.assertj.core.api.Assertions.assertThat;

/** Official single-writer dynamic assignment, index reopening and ordinary Native input shape. */
class PaimonDynamicBucketNativeShapeSdkTest {
    private static final Identifier TABLE = Identifier.create("db", "dynamic_native_shape");
    private static final int TARGET_ROWS_PER_BUCKET = 4;
    private static final int MAX_BUCKETS = 16;

    @TempDir Path directory;

    @Test
    void reopensOfficialDynamicBucketAssignmentsAndPreservesEveryNativeLsmMember() throws Exception {
        var options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("value", DataTypes.STRING()).primaryKey("id").option("bucket", "-1")
                    .option("file.format", "parquet").option("write-only", "true")
                    .option("dynamic-bucket.target-row-num", Integer.toString(TARGET_ROWS_PER_BUCKET))
                    .option("dynamic-bucket.max-buckets", Integer.toString(MAX_BUCKETS)).build(), false);

            var initial = new LinkedHashMap<Long, String>();
            for (long id = 1; id <= 24; id++) {
                initial.put(id, "original-" + id);
            }
            var buckets = write(catalog, initial, RowKind.INSERT);
            Set<Integer> actualBuckets = Set.copyOf(buckets.values());
            assertThat(actualBuckets).hasSizeGreaterThan(1);
            var first = reload(catalog).latestSnapshot().orElseThrow();
            assertOfficialIndex(catalog, first, actualBuckets);

            var replacement = new LinkedHashMap<Long, String>();
            initial.keySet().forEach(id -> replacement.put(id, "replacement-" + id));
            assertThat(write(catalog, replacement, RowKind.UPDATE_AFTER)).isEqualTo(buckets);
            var second = reload(catalog).latestSnapshot().orElseThrow();
            assertThat(second.id()).isEqualTo(first.id() + 1);
            assertOfficialIndex(catalog, second, actualBuckets);

            verifyRead(catalog, first, initial, actualBuckets);
            verifyRead(catalog, second, replacement, actualBuckets);

            var table = reload(catalog);
            var before = PaimonManifestClosure.inspectDynamicHashKey(table, second, table.fileIO(),
                    PaimonManifestClosure.Budget.maximum(), () -> {});
            var exact = verifyRetainedDynamicMembership(table, first, second, before);
            for (var provider : java.util.List.of(StorageType.S3, StorageType.OSS)) {
                verifyDynamicNativePlanning(table, first, second, before, provider, -1);
            }
            var groups = PaimonDynamicHashBucketGroups.plan(table, second, before,
                    PaimonCompactionStageMessage.MAX_FILES, Long.MAX_VALUE, () -> {});
            assertThat(groups).extracting(PaimonCompactionInputGroup::bucket)
                    .containsExactlyElementsOf(new java.util.TreeSet<>(actualBuckets));
            var settled = new java.util.ArrayList<PaimonCompactionStageMessage.Verified>();
            String commitOwner = Sha256Digests.sha256Hex("private-dynamic-rewrite-" + UUID.randomUUID());
            for (var group : groups) {
                assertThat(group.partition()).isEqualTo(BinaryRow.EMPTY_ROW);
                assertThat(group.totalBuckets()).isEqualTo(-1);
                var wire = PaimonCompactionGroupCodec.encodeDynamicHash(table, second, before, group.bucket(),
                        PaimonCompactionStageMessage.MAX_FILES, Long.MAX_VALUE, () -> {});
                var roundTrip = PaimonCompactionGroupCodec.decodeDynamicHash(table, second, before,
                        wire.bytes(), wire.sha256(), PaimonCompactionStageMessage.MAX_FILES, Long.MAX_VALUE, () -> {});
                assertThat(roundTrip.bucket()).isEqualTo(group.bucket());
                assertThat(roundTrip.files()).containsExactlyElementsOf(group.files());
                settled.add(verifyDetachedBucketRewrite(table, second, before, wire, roundTrip, commitOwner));
                org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                        PaimonCompactionGroupCodec.decodeMetadata(second, wire.bytes(), wire.sha256()))
                        .isInstanceOf(java.io.IOException.class);
                org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                        PaimonCompactionGroupCodec.decodeDynamicHash(table, first, before, wire.bytes(), wire.sha256(),
                                PaimonCompactionStageMessage.MAX_FILES, Long.MAX_VALUE, () -> {}))
                        .isInstanceOf(java.io.IOException.class);
                assertThat(group.files()).extracting(DataFileMeta::fileName).containsExactlyInAnyOrderElementsOf(
                        before.physical().dataFiles().values().stream().filter(f -> f.bucket() == group.bucket())
                                .map(file -> before.sdkFiles().get(file.uri()).fileName()).toList());
            }
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> PaimonDynamicHashBucketGroups.plan(
                    table, first, before, PaimonCompactionStageMessage.MAX_FILES, Long.MAX_VALUE, () -> {}))
                    .isInstanceOf(java.io.IOException.class);
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> PaimonDynamicHashBucketGroups.plan(
                    table, second, before, PaimonCompactionStageMessage.MAX_FILES, 1, () -> {}))
                    .isInstanceOf(java.io.IOException.class);
            try (var sdk = table.newCommit(commitOwner)) {
                sdk.withOperation(Snapshot.Operation.WRITE);
                sdk.commit(settled.stream().map(PaimonCompactionStageMessage.Verified::message).toList());
            }
            var after = reload(catalog);
            var compacted = after.latestSnapshot().orElseThrow();
            assertThat(compacted.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
            var compact = PaimonManifestClosure.inspectDynamicHashKey(after, compacted, after.fileIO(),
                    PaimonManifestClosure.Budget.maximum(), () -> {});
            PaimonCompactionDelta.inspectDynamicHash(after, second, before, compacted, compact, settled, () -> {});
            for (var provider : java.util.List.of(StorageType.S3, StorageType.OSS)) {
                verifyDynamicNativePlanning(after, second, compacted, compact, provider, replacement.size());
            }
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> PaimonCompactionDelta.inspectDynamicHash(
                    after, second, before, compacted, compact, settled.subList(1, settled.size()), () -> {}))
                    .isInstanceOf(java.io.IOException.class).hasMessageContaining("settled data");
            verifyCompactedMembership(after, second, compacted, compact, exact, groups, settled);
            assertThat(compact.bucketIndexes()).isEqualTo(before.bucketIndexes());
            assertThat(compact.physical().dataFiles().keySet()).isNotEqualTo(before.physical().dataFiles().keySet());
            verifyRead(catalog, first, initial, actualBuckets);
            verifyRead(catalog, compacted, replacement, actualBuckets);
        }
    }

    private static void verifyCompactedMembership(FileStoreTable after, Snapshot second, Snapshot compacted,
            PaimonManifestClosure.DynamicHashSelection compact, PaimonSnapshotCommitPolicy.VerifiedDynamicHash exact,
            java.util.List<PaimonCompactionInputGroup> groups,
            java.util.List<PaimonCompactionStageMessage.Verified> settled) throws Exception {
        var publication = exact.publication();
        var head = PaimonCatalogAppendSession.head(
                publication.root(), publication.revision(), publication.snapshot());
        // Reopen typed Worker receipts and the independently built successor under the same object route.
        var restoredStages = new java.util.ArrayList<PaimonCompactionStageMessage.Verified>();
        try (var retainedCandidate = PaimonSharedObjectFileIOTest.snapshotInput(after, head, compact.physical(),
                (key, ordinal) -> stableVersion(key))) {
            var candidateTable = PaimonRetainedSchema.open(head, publication.root().schemaFingerprint(),
                    compacted, retainedCandidate, PaimonManifestClosure.Budget.maximum()).table();
            for (int i = 0; i < groups.size(); i++) {
                var group = groups.get(i);
                var descriptor = new PaimonCompactionGroupCodec.Inputs(
                        group.partition(), group.bucket(), group.totalBuckets(), group.files());
                restoredStages.add(PaimonCompactionStageMessage.decodeDynamicHash(candidateTable, second,
                        exact.selected(), descriptor, PaimonCommitMessageCodec.encode(settled.get(i).message()),
                        () -> {}));
            }
            var admitted = PaimonSnapshotCommitPolicy.dynamicHashCompactionMembership(
                    head, second, compacted, exact, retainedCandidate, restoredStages, () -> {});
            assertThat(admitted.dataFiles()).hasSameSizeAs(compact.physical().dataFiles());
        }
        try (var overwritten = PaimonSharedObjectFileIOTest.snapshotInput(after, head, compact.physical(),
                (key, ordinal) -> "replacement-" + stableVersion(key))) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> PaimonSnapshotCommitPolicy
                    .dynamicHashCompactionMembership(head, second, compacted, exact, overwritten, restoredStages,
                            () -> {})).isInstanceOf(java.io.IOException.class)
                    .hasMessageContaining("surviving original provider version");
        }
    }

    private static PaimonSnapshotCommitPolicy.VerifiedDynamicHash verifyRetainedDynamicMembership(
            FileStoreTable table, Snapshot previous, Snapshot snapshot,
            PaimonManifestClosure.DynamicHashSelection original)
            throws Exception {
        var fixture = new PaimonSharedObjectFileIOTest.Owner(StorageType.S3, false);
        String namespace = PaimonSharedObjectFileIOTest.location(fixture).revisionScopeSha256();
        var head = new PaimonSnapshotCommitPolicy.Head(UUID.randomUUID(), "main", "s3://bucket/root/events",
                namespace, UUID.randomUUID(), snapshot.id());
        String schema = PaimonTableIdentity.schemaFingerprint(table.schema());
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "installed", 1),
                "tenant", head.tableId(), head.branch(), "db", "events", head.scope(), snapshot.schemaId(), schema);
        var limits = PaimonManifestClosure.Budget.maximum();
        try (var retained = PaimonSharedObjectFileIOTest.snapshotInput(table, head, original.physical(),
                (key, ordinal) -> stableVersion(key))) {
            var bound = PaimonRetainedSchema.open(head, schema, snapshot, retained, limits);
            var receipts = new java.util.ArrayList<CatalogObjectMembership.Receipt>();
            for (var required : original.physical().objects()) {
                String uri = head.tableRoot() + required.uri().substring(original.tableRoot().length());
                var originalMember = retained.admittedMember(uri);
                receipts.add(new CatalogObjectMembership.Receipt(head.namespaceId(), uri,
                        originalMember.revision().versionId(), originalMember.revision().sizeBytes(),
                        originalMember.sha256()));
            }
            var membership = CatalogObjectMembership.retained(head.scope(), receipts.iterator());
            var request = new org.apache.paimon.rest.requests.CommitTableRequest(
                    head.tableId().toString(), previous.uuid(), snapshot, java.util.List.of());
            var requestWire = org.apache.paimon.utils.JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.writer()
                    .with(org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.SerializationFeature
                            .ORDER_MAP_ENTRIES_BY_KEYS).writeValueAsBytes(request);
            var proposal = new PaimonCatalogProposal(head.tableId(), head.branch(), head.scope(), UUID.randomUUID(),
                    previous.id(), "a".repeat(64), PaimonSnapshotCommitPolicy.requestDigest(request),
                    requestWire, membership.digest(head.scope()));
            var publication = new PaimonRetainedPublication(root, head.revision(), snapshot.id(),
                    proposal.fingerprint(), proposal.requestDigest(), proposal.membershipDigest(), receipts.size());
            var verified = PaimonSnapshotCommitPolicy.dynamicHashPlanningSelection(
                    head, snapshot, bound, retained, publication, () -> {});
            var reopened = verified.selected();
            verifyDynamicPlanner(bound.table(), snapshot, verified, proposal);
            assertThat(reopened.bucketIndexes().keySet()).containsExactlyElementsOf(original.bucketIndexes().keySet());
            assertThat(reopened.physical().objects()).hasSameSizeAs(original.physical().objects());
            for (var entry : reopened.dataByBucket().entrySet()) {
                int bucket = entry.getKey();
                long dataBytes = entry.getValue().stream().mapToLong(PaimonManifestClosure.DataFile::bytes).sum();
                var grant = PaimonDynamicHashBucketGroups.retainedGroup(bound.table(), snapshot, verified,
                        bucket, PaimonCompactionStageMessage.MAX_FILES, Long.MAX_VALUE, () -> {});
                var selectedIndexes = reopened.bucketIndexes().get(bucket);
                assertThat(grant.inputBytes()).isEqualTo(dataBytes + selectedIndexes.stream()
                        .mapToLong(CatalogObjectMembership.Required::expectedBytes).sum());
                assertThat(grant.members()).extracting(CatalogObjectMembership.ExactReceipt::uri).containsAll(
                        selectedIndexes.stream().map(CatalogObjectMembership.Required::uri).toList());
                assertThat(PaimonCompactionGroupCodec.decodeDynamicHash(bound.table(), snapshot, reopened,
                        grant.encoded().bytes(), grant.encoded().sha256(), PaimonCompactionStageMessage.MAX_FILES,
                        grant.inputBytes(), () -> {}).bucket()).isEqualTo(bucket);
                org.assertj.core.api.Assertions.assertThatThrownBy(() -> PaimonDynamicHashBucketGroups
                        .retainedGroup(bound.table(), snapshot, verified, bucket,
                                PaimonCompactionStageMessage.MAX_FILES, dataBytes, () -> {})).isInstanceOf(java.io.IOException.class)
                        .hasMessageContaining("hash index");
            }
            var wrongDigest = new PaimonRetainedPublication(root, head.revision(), snapshot.id(),
                    publication.fingerprint(), publication.requestSha256(), "c".repeat(64), receipts.size());
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> PaimonSnapshotCommitPolicy
                    .dynamicHashPlanningSelection(head, snapshot, bound, retained, wrongDigest, () -> {}))
                    .isInstanceOf(java.io.IOException.class).hasMessageContaining("complete membership");
            return verified;
        }
    }

    private static void verifyDynamicNativePlanning(FileStoreTable table, Snapshot previous, Snapshot snapshot,
            PaimonManifestClosure.DynamicHashSelection before, StorageType provider, long expectedRows)
            throws Exception {
        var fixture = new PaimonSharedObjectFileIOTest.Owner(provider, false);
        var profile = PaimonSharedObjectFileIOTest.location(fixture).profile();
        String warehouse = (provider == StorageType.S3 ? "s3" : "oss") + "://bucket/root";
        String uri = warehouse + "/events";
        var location = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                org.pangrova.protocol.source.ExactSourceReadContract.PAIMON_REVISION_PROFILE,
                provider, uri, profile.endpoint(), profile.region(), profile.credentials(), profile.options());
        var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), uri);
        var catalog = new SourceCatalogDeployment("lake", "dynamic-reads", 1);
        var declaration = new SourceCatalogDeclaration(catalog, "paimon",
                Map.of("metastore", "pangrova", "warehouse", warehouse), Set.of("tenant"));
        String fingerprint = PaimonTableIdentity.schemaFingerprint(table.schema());
        var root = new PaimonRetainedPublication.Root(
                catalog, "tenant", UUID.randomUUID(), "main", "db", "events", scope, snapshot.schemaId(),
                fingerprint);
        var parent = PaimonCatalogAppendSession.head(root, UUID.randomUUID(), previous.id());
        var required = new java.util.ArrayList<CatalogObjectMembership.Required>();
        var receipts = new java.util.ArrayList<CatalogObjectMembership.Receipt>();
        for (var entry : before.physical().objects()) {
            var relative = entry.uri().substring(before.tableRoot().length() + 1);
            var remote = uri + "/" + relative;
            var bytes = Files.readAllBytes(Path.of(entry.uri()));
            String version = stableVersion(relative);
            fixture.store.replace(relative, version, bytes);
            required.add(new CatalogObjectMembership.Required(remote, entry.expectedBytes()));
            receipts.add(new CatalogObjectMembership.Receipt(scope.namespaceId(), remote, version, bytes.length,
                    Sha256Digests.sha256Hex(bytes)));
        }
        var membership = PaimonSnapshotCommitPolicy.verifySelection(parent, snapshot, required.iterator(),
                receipts.iterator());
        var kind = snapshot.commitKind() == Snapshot.CommitKind.COMPACT
                ? PaimonAcceptedRequestKind.COMPACT : PaimonAcceptedRequestKind.APPEND;
        var marked = PaimonSnapshotCommitPolicy.mark(snapshot, PaimonSnapshotCommitPolicy.properties(
                parent, membership, kind == PaimonAcceptedRequestKind.COMPACT));
        var request = new org.apache.paimon.rest.requests.CommitTableRequest(
                root.tableUuid().toString(), previous.uuid(), marked, java.util.List.of());
        var claim = new PaimonSnapshotCommitPolicy.Claim(snapshot.commitUser(),
                PaimonSnapshotCommitPolicy.requestDigest(request));
        var proposal = PaimonSnapshotCommitPolicy.proposal(parent, claim, membership, request, kind);
        var publication = new PaimonRetainedPublication(root, UUID.randomUUID(), snapshot.id(),
                proposal.fingerprint(), proposal.requestDigest(), proposal.membershipDigest(), receipts.size());
        var accepted = new PaimonAcceptedRequest(publication, proposal, kind);
        var candidates = new java.util.ArrayList<org.pangrova.protocol.catalog.PaimonRetainedFileRead.Candidate>();
        var selection = PaimonRetainedMergeScan.inspectDynamicHash(accepted, receipts.iterator(), location,
                () -> new PaimonSharedObjectFileIOTest.Owner(provider, fixture.store), declaration,
                provider == StorageType.OSS, proof -> assertThat(proof).isEqualTo(publication),
                () -> {}, candidates::addAll);
        assertThat(selection.statistics().sourceWorkUnits()).isEqualTo(before.dataByBucket().size());
        assertThat(selection.statistics().rowCount()).isEqualTo(expectedRows);
        assertThat(selection.statistics().dataSize()).isEqualTo(
                before.sdkFiles().values().stream().mapToLong(DataFileMeta::fileSize).sum());
        PaimonDynamicStatisticsAssertions.verify(table, fixture, profile, accepted, receipts, selection.statistics());
        assertThat(candidates).hasSize(before.dataByBucket().size());
        for (var candidate : candidates) {
            var exact = candidate.descriptor();
            var detail = exact.getFileDetail().getPaimon();
            assertThat(detail.getNeedsMerge()).isTrue();
            assertThat(candidate.ordinals()).hasSameSizeAs(before.dataByBucket().get(detail.getBucketId()));
            var originalMembers = before.dataByBucket().get(detail.getBucketId());
            assertThat(detail.getLsmLevelsList().stream().flatMap(level -> level.getFilesList().stream())
                    .allMatch(PhysicalFileReference::hasExactRevision)).isTrue();
            assertThat(detail.getLsmLevelsList().stream().mapToInt(LsmLevelDetail::getFilesCount).sum())
                    .isEqualTo(originalMembers.size());
        }
    }

    private static void verifyDynamicPlanner(FileStoreTable table, Snapshot parent,
            PaimonSnapshotCommitPolicy.VerifiedDynamicHash verified, PaimonCatalogProposal proposal) throws Exception {
        var publication = verified.publication();
        var root = publication.root();
        var declaration = new SourceCatalogDeclaration(root.deployment(), "paimon", Map.of("metastore", "pangrova"),
                Set.of(root.tenant()));
        String schemaJson = org.apache.paimon.utils.JsonSerdeUtil.toJson(table.schema());
        var seed = new PaimonInitialSchema(root.schemaFingerprint(), root.scope().tableRoot() + "/schema/schema-0",
                schemaJson, org.pangrova.common.crypto.Sha256Digests.sha256Hex(schemaJson));
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), root.tableUuid(), "leader", 1,
                PaimonCompactionAuthority.version(publication).token());
        var admission = new PaimonCompactionAuthority.Admission(
                new SourceTableKey(root.tenant(), new SchemaTableName(root.schema(), root.table())),
                "maintainer", run, new PaimonAcceptedRequest(publication, proposal, PaimonAcceptedRequestKind.APPEND),
                seed, declaration);
        var physical = new PaimonCompactionGroupBudget(64, 16_000_000, 64, 16_000_000);
        var planner = new PaimonRetainedDynamicHashMaintenance(admission, table, parent, verified, physical);
        var id = new TableIdentity("PAIMON", root.tableUuid().toString(), root.scope().tableRoot(),
                root.schemaFingerprint());
        var limits = new CompactionPlan.Budget(1, 1_000_000, 64, 16_000_000, 16_000_000_000L, 64, 16_000_000);
        var plan = planner.plan(run, id, limits, () -> {});
        var cursor = CompactionPlanPage.Cursor.start(plan);
        var buckets = new java.util.ArrayList<Integer>();
        while (true) {
            var page = planner.nextPage(cursor, () -> {});
            assertThat(page.groups()).hasSize(1);
            var group = page.groups().get(0);
            buckets.add(group.scope().bucket().orElseThrow());
            assertThat(PaimonWorkerCompactionResources.matchesRole(
                    PaimonRetainedCompactionCohort.DYNAMIC_HASH, group)).isTrue();
            assertThat(PaimonWorkerCompactionResources.matchesRole(
                    PaimonRetainedCompactionCohort.ORIGINAL, group)).isFalse();
            assertThat(PaimonWorkerCompactionResources.matchesRole(
                    PaimonRetainedCompactionCohort.FIXED_MOW, group)).isFalse();
            assertThat(planner.retainedInputs(page, group, () -> {}).stream()
                    .mapToLong(receipt -> receipt.revision().sizeBytes()).sum()).isEqualTo(group.inputBytes());
            planner.releasePlan();
            assertThat(planner.nextPage(cursor, () -> {})).isEqualTo(page);
            if (page.next().isEmpty()) break;
            cursor = page.next().orElseThrow();
        }
        assertThat(buckets).containsExactlyElementsOf(verified.selected().dataByBucket().keySet());
    }

    private static String stableVersion(String key) {
        return "fixture-" + org.pangrova.common.crypto.Sha256Digests.sha256Hex(key);
    }

    private PaimonCompactionStageMessage.Verified verifyDetachedBucketRewrite(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.DynamicHashSelection original, PaimonCompactionGroupCodec.Encoded wire,
            PaimonCompactionGroupCodec.Inputs group, String owner) throws Exception {
        var budget = new PaimonCompactionGroupBudget(PaimonCompactionStageMessage.MAX_FILES, 16L * 1024 * 1024,
                PaimonCompactionStageMessage.MAX_FILES, 16L * 1024 * 1024);
        try (var stage = PaimonAppendCompactionStage.dynamicHash(table, parent, original, wire.bytes(), wire.sha256(),
                owner, directory.resolve(owner + "-" + group.bucket()), budget, 1024 * 1024, () -> {})) {
            var result = stage.execute(() -> {});
            assertThat(result.input().physicalObjects()).isGreaterThan(group.files().size());
            assertThat(result.output().physicalObjects()).isPositive();
            var decoded = PaimonCompactionStageMessage.decodeDynamicHash(table, parent, original, group,
                    result.message().wire(), () -> {});
            assertThat(decoded.effect().removed()).hasSize(group.files().size());
            assertThat(decoded.effect().produced()).isNotEmpty();
            assertThat(decoded.digest()).isEqualTo(result.message().digest());
            assertThat(table.latestSnapshot().orElseThrow().uuid()).isEqualTo(parent.uuid());
            return decoded;
        }
    }

    private Map<Long, Integer> write(Catalog catalog, Map<Long, String> rows, RowKind kind) throws Exception {
        var table = reload(catalog);
        assertThat(table.bucketMode()).isEqualTo(BucketMode.HASH_DYNAMIC);
        assertThat(table.coreOptions().writeOnly()).isTrue();
        String user = Sha256Digests.sha256Hex("official-dynamic-" + UUID.randomUUID());
        var assigner = new HashBucketAssigner(table.snapshotManager(), user, table.store().newIndexFileHandler(),
                1, 1, 0, TARGET_ROWS_PER_BUCKET, MAX_BUCKETS);
        var extractor = new DynamicBucketRowKeyExtractor(table.schema());
        var assignments = new LinkedHashMap<Long, Integer>();
        try (var io = new IOManagerImpl(directory.resolve(user).toString());
                var writer = table.newWrite(user); var commit = table.newCommit(user)) {
            writer.withIOManager(io);
            for (var entry : rows.entrySet()) {
                var row = GenericRow.ofKind(kind, entry.getKey(), BinaryString.fromString(entry.getValue()));
                extractor.setRecord(row);
                int bucket = assigner.assign(extractor.partition(), extractor.trimmedPrimaryKey().hashCode());
                assertThat(bucket).isBetween(0, MAX_BUCKETS - 1);
                assignments.put(entry.getKey(), bucket);
                writer.write(row, bucket);
            }
            var messages = writer.prepareCommit();
            assertThat(messages).isNotEmpty();
            assigner.prepareCommit(BatchWriteBuilder.COMMIT_IDENTIFIER);
            commit.withOperation(Snapshot.Operation.WRITE);
            commit.commit(messages);
        }
        return assignments;
    }

    private static void assertOfficialIndex(Catalog catalog, Snapshot snapshot, Set<Integer> buckets)
            throws Exception {
        var table = reload(catalog);
        assertThat(snapshot.commitKind()).isEqualTo(Snapshot.CommitKind.APPEND);
        assertThat(snapshot.indexManifest()).isNotNull();
        var indexes = table.store().newIndexFileHandler().scan(snapshot, HASH_INDEX);
        assertThat(indexes).extracting(entry -> entry.bucket()).containsExactlyInAnyOrderElementsOf(buckets);
        for (var entry : indexes) {
            assertThat(entry.partition()).isEqualTo(BinaryRow.EMPTY_ROW);
            var paths = table.store().pathFactory().indexFileFactory(entry.partition(), entry.bucket());
            var path = Path.of(paths.toPath(entry.indexFile()).toString());
            assertThat(Files.isRegularFile(path)).isTrue();
            assertThat(Files.size(path)).isPositive().isEqualTo(entry.indexFile().fileSize());
        }
    }

    private static void verifyRead(Catalog catalog, Snapshot snapshot, Map<Long, String> expected,
            Set<Integer> buckets) throws Exception {
        var table = reload(catalog);
        assertThat(table.snapshotManager().snapshot(snapshot.id()).uuid()).isEqualTo(snapshot.uuid());
        var selected = table.copy(Map.of("scan.snapshot-id", Long.toString(snapshot.id())));
        var builder = selected.newReadBuilder();
        var plan = builder.newScan().plan();
        var official = new HashMap<String, SdkMember>();
        for (var split : plan.splits()) {
            var data = (DataSplit) split;
            assertThat(data.deletionFiles()).isEmpty();
            for (var file : data.dataFiles()) {
                assertThat(official.put(PaimonDataFileExtractor.buildFilePath(data, file),
                        new SdkMember(data.bucket(), file))).isNull();
            }
        }
        assertThat(official.values().stream().map(SdkMember::bucket).collect(Collectors.toSet()))
                .isEqualTo(buckets);
        var frozen = PaimonManifestClosure.inspectDynamicHashKey(table, snapshot, table.fileIO(),
                PaimonManifestClosure.Budget.maximum(), () -> {});
        assertThat(frozen.snapshotId()).isEqualTo(snapshot.id());
        assertThat(frozen.snapshotUuid()).isEqualTo(snapshot.uuid());
        assertThat(frozen.physical().dataFiles().keySet()).containsExactlyInAnyOrderElementsOf(official.keySet());
        assertThat(frozen.bucketIndexes().keySet()).containsExactlyInAnyOrderElementsOf(buckets);
        for (var entry : table.store().newIndexFileHandler().scan(snapshot, HASH_INDEX)) {
            var file = table.store().pathFactory().indexFileFactory(entry.partition(), entry.bucket())
                    .toPath(entry.indexFile()).toString();
            assertThat(frozen.bucketIndexes().get(entry.bucket())).anySatisfy(index -> {
                assertThat(index.uri()).isEqualTo(file);
                assertThat(index.expectedBytes()).isEqualTo(entry.indexFile().fileSize());
            });
        }
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> PaimonManifestClosure.inspectDynamicHashKey(
                table, snapshot, table.fileIO(), new PaimonManifestClosure.Budget(1, 1, 1, 1, 1), () -> {}))
                .isInstanceOf(IllegalArgumentException.class);
        var rows = new HashMap<Long, String>();
        try (var reader = builder.newRead().createReader(plan).toCloseableIterator()) {
            while (reader.hasNext()) {
                var row = reader.next();
                assertThat(rows.put(row.getLong(0), row.getString(1).toString())).isNull();
            }
        }
        assertThat(rows).isEqualTo(expected);
        verifyNativeShape(catalog, snapshot, official);
    }

    private static void verifyNativeShape(Catalog catalog, Snapshot snapshot, Map<String, SdkMember> official)
            throws Exception {
        var remaining = new HashMap<>(official);
        try (var registry = new PaimonSplitRegistry()) {
            var metadata = new PaimonMetadata(catalog, "dynamic_fixture", registry);
            var session = new ReadSession();
            metadata.beginQuery(session);
            var table = (PaimonTableHandle) metadata.getTableHandle(
                    session, new SchemaTableName("db", "dynamic_native_shape"));
            var binding = metadata.bindRead(session, table.withTimeTravelSnapshot(Long.toString(snapshot.id())));
            var source = new PaimonSplitManager(metadata.getCatalogName(), catalog, registry).getBoundSplits(null, session, metadata,
                    binding, DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard());
            try {
                while (!source.isFinished()) {
                    for (var next : source.getNextBatch(MAX_BUCKETS)) {
                        verifyNativeSplit((PaimonSplit) next, snapshot, remaining);
                    }
                }
            } finally {
                source.close();
            }
            metadata.validateReadBinding(session, binding);
        }
        assertThat(remaining).isEmpty();
    }

    private static void verifyNativeSplit(PaimonSplit split, Snapshot snapshot, Map<String, SdkMember> remaining) {
        var fileDetail = DataSplitProtoCodec.fileDetail(split.toDataSplit());
        var detail = fileDetail.getPaimon();
        assertThat(detail.getSnapshotId()).isEqualTo(snapshot.id());
        assertThat(detail.getReadMode()).isEqualTo(PaimonReadMode.PAIMON_READ_MODE_PRIMARY_KEY);
        assertThat(detail.getPrimaryKeysList()).containsExactly("id");
        assertThat(detail.getMergeEngine()).isEqualTo(PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE);
        assertThat(detail.getChangelogProducer()).isEqualTo(PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE);
        assertThat(detail.getNeedsMerge()).isTrue();
        assertThat(detail.getDeletionVectorsEnabled()).isFalse();
        assertThat(detail.getLsmLevelsList()).isNotEmpty();
        for (var level : detail.getLsmLevelsList()) {
            for (var file : level.getFilesList()) {
                var expected = remaining.remove(file.getOpaqueLocation());
                assertThat(expected).isNotNull();
                assertThat(detail.getBucketId()).isEqualTo(expected.bucket());
                assertThat(level.getLevel()).isEqualTo(expected.file().level());
                verifyNativeFile(file, expected.file());
            }
        }
    }

    private static void verifyNativeFile(PhysicalFileReference actual, DataFileMeta expected) {
        assertThat(actual.getFileSize()).isEqualTo(expected.fileSize());
        assertThat(actual.getMinSequenceNumber()).isEqualTo(expected.minSequenceNumber());
        assertThat(actual.getMaxSequenceNumber()).isEqualTo(expected.maxSequenceNumber());
        var scan = actual.getScan();
        assertThat(scan.getFileSchemaId()).isEqualTo(expected.schemaId());
        assertThat(scan.getPhysicalRows()).isEqualTo(expected.rowCount());
        assertThat(scan.getRowStart()).isZero();
        assertThat(scan.getRowEnd()).isEqualTo(expected.rowCount());
        assertThat(scan.hasDeletionVector()).isFalse();
        assertThat(actual.hasExactRevision()).isFalse();
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private record SdkMember(int bucket, DataFileMeta file) {}

    private static final class ReadSession implements ConnectorSession, ConnectorQueryAuthority {
        @Override public String queryId() { return "paimon-dynamic-native-shape"; }
        @Override public boolean isClosed() { return false; }
        @Override public void requireDrained() { throw new AssertionError("Read planning cannot claim cleanup"); }
        @Override public ConnectorQueryOperation enterOperation() { return () -> {}; }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("dynamic_fixture"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of(); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(this); }
    }
}

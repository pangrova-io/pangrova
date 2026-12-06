package org.pangrova.connector.paimon;

import org.pangrova.protocol.catalog.PaimonAppendAuthority;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.CatalogLoader;
import org.apache.paimon.catalog.CatalogSnapshotCommit;
import org.apache.paimon.catalog.DelegateCatalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonStagedFileIOTest {
    @TempDir java.nio.file.Path scratch;

    @Test
    void catalogExecutionEnvironmentCannotSerializeItsBoundAuthority() throws Exception {
        var environment = PaimonCatalogAppendSession.environment(null, null);
        try (var bytes = new java.io.ByteArrayOutputStream(); var out = new java.io.ObjectOutputStream(bytes)) {
            assertThatThrownBy(() -> out.writeObject(environment))
                    .isInstanceOf(java.io.NotSerializableException.class)
                    .hasMessageContaining("current execution");
        }
    }

    @Test
    void actualOfficialSdkFileStoreWriterUsesReservedSharedIoForSuccessiveAppends() throws Exception {
        var local = new LocalFileIO();
        try (var catalog = new FileSystemCatalog(local, new Path(scratch.resolve("local").toString()))) {
            var original = PaimonAppendManifestClosureTest.table(catalog);
            for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
                writeTwoGenerations(catalog, original, provider);
            }
        }
    }

    private void writeTwoGenerations(FileSystemCatalog catalog, FileStoreTable schema, StorageType provider)
            throws Exception {
        var fixture = new PaimonSharedObjectFileIOTest.Owner(provider, false);
        var profile = PaimonSharedObjectFileIOTest.location(fixture).profile();
        String uri = (provider == StorageType.S3 ? "s3" : "oss") + "://bucket/root/events";
        var location = ObjectLocation.forRoot(profile.name(), provider, uri, profile.endpoint(),
                profile.region(), profile.credentials(), profile.options());
        var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), uri);
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "installed", 1),
                "tenant", UUID.randomUUID(), "main", "db", "events", scope, 0,
                PaimonTableIdentity.schemaFingerprint(schema.schema()));
        var head = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri, scope.namespaceId(),
                UUID.randomUUID(), 0);
        var first = append(catalog, schema, location, fixture, root, head, Optional.empty(), Optional.empty(), 101L);
        var next = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri, scope.namespaceId(),
                UUID.randomUUID(), 1);
        var published = new PaimonRetainedPublication(root, next.revision(), 1, first.proposal.fingerprint(),
                first.proposal.requestDigest(), first.proposal.membershipDigest(), first.receipts.size());
        // Every mutable current key is replaced with the same byte count, including the prior manifests.
        for (var entry : fixture.store.current.entrySet()) {
            fixture.store.replace(entry.getKey(), UUID.randomUUID().toString(), new byte[(int) entry.getValue().size()]);
        }
        var second = append(catalog, schema, location, fixture, root, next,
                Optional.of(new PaimonAcceptedRequest(published, first.proposal, PaimonAcceptedRequest.Kind.APPEND)),
                Optional.of(first.acceptedInventory(root.scope())), 202L);
        var previousData = first.receipts.stream().filter(r -> r.uri().endsWith(".parquet")).toList();
        var currentData = second.receipts.stream().filter(r -> r.uri().endsWith(".parquet")).toList();
        assertThat(previousData).hasSize(1);
        assertThat(currentData).hasSize(2).containsAll(previousData);
        // Scan both accepted generations through the SDK's real manifest/parquet readers while current objects lie.
        var finalHead = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri, scope.namespaceId(),
                UUID.randomUUID(), 2);
        var latest = new PaimonRetainedPublication(root, finalHead.revision(), 2, second.proposal.fingerprint(),
                second.proposal.requestDigest(), second.proposal.membershipDigest(), second.receipts.size());
        for (var entry : fixture.store.current.entrySet()) {
            fixture.store.replace(entry.getKey(), UUID.randomUUID().toString(), new byte[(int) entry.getValue().size()]);
        }
        assertThat(readAccepted(schema, location, fixture, root, next, published, first)).containsExactly(101L);
        assertThat(readAccepted(schema, location, fixture, root, finalHead, latest, second))
                .containsExactlyInAnyOrder(101L, 202L);
        assertThat(fixture.store.heads).isZero();
        assertThat(fixture.store.lists).isZero();
        assertThat(fixture.store.createCalls).isZero();
        assertThat(fixture.store.reservedPuts).isGreaterThan(0);
    }

    private static List<Long> readAccepted(FileStoreTable schema, ObjectLocation location,
            PaimonSharedObjectFileIOTest.Owner fixture, PaimonRetainedPublication.Root root,
            PaimonSnapshotCommitPolicy.Head head, PaimonRetainedPublication receipt, Capture captured) throws Exception {
        var loader = PaimonOriginalAppendParent.from(head, root, root.schemaFingerprint(),
                Optional.of(new PaimonAcceptedRequest(receipt, captured.proposal, PaimonAcceptedRequest.Kind.APPEND)));
        try (var io = PaimonSharedObjectFileIO.published(root.scope().tableRoot(), location,
                new PaimonSharedObjectFileIOTest.Owner(fixture.storageType(), fixture.store),
                captured.acceptedInventory(root.scope()), loader)) {
            var env = PaimonCatalogAppendSession.environment(loader, null);
            var remote = FileStoreTableFactory.create(io, new Path(root.scope().tableRoot()), schema.schema(), env);
            var builder = remote.newReadBuilder();
            var scan = builder.newScan().plan();
            var result = new java.util.ArrayList<Long>();
            try (var rows = builder.newRead().createReader(scan).toCloseableIterator()) {
                while (rows.hasNext()) result.add(rows.next().getLong(0));
            }
            return result;
        }
    }

    @Test
    void aggregateSpoolFailureAndUncertainPutCannotBeSealedOrRetried() throws Exception {
        var fixture = new PaimonSharedObjectFileIOTest.Owner(StorageType.S3, false);
        var profile = PaimonSharedObjectFileIOTest.location(fixture).profile();
        String uri = "s3://bucket/root/events";
        var location = ObjectLocation.forRoot(profile.name(), fixture.storageType(), uri, profile.endpoint(),
                profile.region(), profile.credentials(), profile.options());
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "installed", 1),
                "tenant", UUID.randomUUID(), "main", "db", "events",
                new CatalogObjectMembership.Scope(location.revisionScopeSha256(), uri), 0, "1".repeat(64));
        var genesis = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri,
                root.scope().namespaceId(), UUID.randomUUID(), 0);
        var plan = new PaimonStagedObject.Plan(root, genesis.revision(), 0, "2".repeat(64));
        var parent = PaimonOriginalAppendParent.from(genesis, root, root.schemaFingerprint(), Optional.empty());
        var journal = new PaimonSharedObjectFileIOTest.StageJournal();
        try (var io = PaimonSharedObjectFileIO.staging(plan, parent, Optional.empty(), journal, location,
                new PaimonSharedObjectFileIOTest.Owner(fixture.storageType(), fixture.store), scratch, 4, 7)) {
            var first = io.newOutputStream(new Path(uri + "/manifest/first"), false);
            assertThatThrownBy(() -> io.freezeStagedMembers()).hasMessageContaining("drafts");
            assertThatThrownBy(() -> io.newOutputStream(new Path(uri + "/manifest/second"), false))
                    .hasMessageContaining("aggregate SDK spool");
            assertThatThrownBy(first::close).isInstanceOf(java.io.IOException.class);
            assertThatThrownBy(io::freezeStagedMembers).hasMessageContaining("successfully");
        }
        assertThat(fixture.store.reservedPuts).isZero();
        try (var io = PaimonSharedObjectFileIO.staging(plan, parent, Optional.empty(), journal, location,
                new PaimonSharedObjectFileIOTest.Owner(fixture.storageType(), fixture.store), scratch, 4, 8)) {
            var output = io.newOutputStream(new Path(uri + "/manifest/too-big"), false);
            assertThatThrownBy(() -> output.write(new byte[5])).hasMessageContaining("byte limit");
            assertThatThrownBy(output::close).hasMessageContaining("draft aborted");
            assertThatThrownBy(io::freezeStagedMembers).hasMessageContaining("successfully");
        }
        try (var io = PaimonSharedObjectFileIO.staging(plan, parent, Optional.empty(), journal, location,
                new PaimonSharedObjectFileIOTest.Owner(fixture.storageType(), fixture.store), scratch, 4, 8)) {
            var unknown = new Path(uri + "/manifest/unknown");
            var output = io.newOutputStream(unknown, false);
            output.write(7);
            fixture.store.losePutReply = true;
            assertThatThrownBy(output::close).hasMessageContaining("reply");
            assertThatThrownBy(() -> io.newOutputStream(unknown, false)).hasMessageContaining("no longer admits");
            assertThatThrownBy(io::freezeStagedMembers).hasMessageContaining("successfully");
            assertThat(io.delete(unknown, false)).isFalse();
        }
        assertThat(fixture.store.reservedPuts).isOne();
        try (var leftovers = java.nio.file.Files.list(scratch)) {
            assertThat(leftovers).isEmpty();
        }
    }

    @Test
    void multiWindowDraftVerifiesExactRangesWithoutWholeFileBufferInTheStagingLayer() throws Exception {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var fixture = new PaimonSharedObjectFileIOTest.Owner(provider, false);
            var profile = PaimonSharedObjectFileIOTest.location(fixture).profile();
            String uri = (provider == StorageType.S3 ? "s3" : "oss") + "://bucket/root/events";
            var location = ObjectLocation.forRoot(profile.name(), provider, uri, profile.endpoint(),
                    profile.region(), profile.credentials(), profile.options());
            var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "installed", 1),
                    "tenant", UUID.randomUUID(), "main", "db", "events",
                    new CatalogObjectMembership.Scope(location.revisionScopeSha256(), uri), 0, "1".repeat(64));
            var genesis = new PaimonSnapshotCommitPolicy.Head(root.tableUuid(), "main", uri,
                    root.scope().namespaceId(), UUID.randomUUID(), 0);
            var parent = PaimonOriginalAppendParent.from(genesis, root, root.schemaFingerprint(), Optional.empty());
            var plan = new PaimonStagedObject.Plan(root, genesis.revision(), 0, "2".repeat(64));
            int mib = 1024 * 1024;
            try (var io = PaimonSharedObjectFileIO.staging(plan, parent, Optional.empty(),
                    new PaimonSharedObjectFileIOTest.StageJournal(), location, fixture, scratch, 20L * mib, 20L * mib)) {
                var path = new Path(uri + "/manifest/wide");
                try (var output = io.newOutputStream(path, false)) {
                    byte[] block = new byte[mib];
                    for (int i = 0; i < 17; i++) {
                        java.util.Arrays.fill(block, (byte) i);
                        output.write(block);
                    }
                    assertThat(output.getPos()).isEqualTo(17L * mib);
                }
                var inventory = io.freezeStagedMembers();
                var member = inventory.members().get(path.toString());
                assertThat(member.revision().sizeBytes()).isEqualTo(17L * mib);
                String version = member.revision().versionId();
                assertThat(fixture.store.ranges).containsExactly(version + ":0:" + 8L * mib,
                        version + ":" + 8L * mib + ":" + 8L * mib, version + ":" + 16L * mib + ":" + mib);
                assertThat(fixture.store.reservedPuts).isOne();
                assertThat(fixture.store.heads).isZero();
                assertThat(fixture.store.lists).isZero();
            }
            try (var localDrafts = java.nio.file.Files.list(scratch)) {
                assertThat(localDrafts).isEmpty();
            }
        }
    }

    private Capture append(FileSystemCatalog catalog, FileStoreTable schema, ObjectLocation location,
            PaimonSharedObjectFileIOTest.Owner fixture, PaimonRetainedPublication.Root root,
            PaimonSnapshotCommitPolicy.Head head, Optional<PaimonAcceptedRequest> previous,
            Optional<PaimonRetainedObjects> members, long value) throws Exception {
        String fingerprint = Sha256Digests.sha256Hex("catalog-append-" + value);
        var planned = new PaimonStagedObject.Plan(root, head.revision(), head.snapshotId(), fingerprint);
        var parent = PaimonOriginalAppendParent.from(head, root, root.schemaFingerprint(), previous);
        var journal = new PaimonSharedObjectFileIOTest.StageJournal();
        var capture = new Capture();
        var closure = new PaimonManifestClosure.Budget(16_000_000, 32, 200, 200, 200_000);
        try (var staged = PaimonSharedObjectFileIO.staging(planned, parent, members, journal, location,
                new PaimonSharedObjectFileIOTest.Owner(fixture.storageType(), fixture.store),
                scratch, 16 * 1024 * 1024, 128 * 1024 * 1024)) {
            if (head.snapshotId() == 0) {
                String json = org.apache.paimon.utils.JsonSerdeUtil.toJson(schema.schema());
                try (var output = staged.newOutputStream(new Path(root.scope().tableRoot() + "/schema/schema-0"), false)) {
                    output.write(json.getBytes(java.nio.charset.StandardCharsets.UTF_8));
                }
            }
            var endpoint = new DelegateCatalog(catalog) {
                @Override public boolean commitSnapshot(Identifier id, String uuid, String baseSnapshotUuid, Snapshot snapshot,
                        List<PartitionStatistics> stats) {
                    assertThat(baseSnapshotUuid).isEqualTo(parent.snapshotUuid());
                    assertThat(snapshot.id()).isEqualTo(head.snapshotId() + 1);
                    assertThat(snapshot.totalRecordCount()).isEqualTo(head.snapshotId() + 1);
                    assertThat(capture.proposal).isNotNull();
                    return true;
                }

                @Override public CatalogLoader catalogLoader() { return catalog.catalogLoader(); }
                @Override public void close() { }
            };
            try (var callback = new PaimonPreparedAppendCommit(new PaimonPreparedAppendCommit.Plan(
                    head, parent.snapshotUuid(), root.schemaFingerprint(), fingerprint, closure,
                    parent.compactionHistory()), sdk -> {
                        capture.inventory = staged.freezeStagedMembers();
                        return PaimonSharedObjectFileIO.retained(root.scope().tableRoot(), location,
                                new PaimonSharedObjectFileIOTest.Owner(fixture.storageType(), fixture.store),
                                capture.inventory);
                    }, capture, new CatalogSnapshotCommit(endpoint, Identifier.create("db", "events"),
                            root.tableUuid().toString()))) {
                var env = PaimonCatalogAppendSession.environment(parent, callback);
                var remote = FileStoreTableFactory.create(staged, new Path(root.scope().tableRoot()), schema.schema(), env);
                try (var writer = remote.newWrite(fingerprint); var commit = remote.newCommit(fingerprint)) {
                    writer.write(GenericRow.of(value));
                    commit.withOperation(Snapshot.Operation.WRITE);
                    commit.commit(writer.prepareCommit());
                }
            }
            assertThatThrownBy(() -> staged.newOutputStream(new Path(root.scope().tableRoot() + "/after"), false))
                    .hasMessageContaining("no longer admits");
        }
        return capture;
    }

    private static final class Capture implements PaimonAppendAuthority.Preparations {
        private PaimonCatalogProposal proposal;
        private List<CatalogObjectMembership.Receipt> receipts;
        private PaimonRetainedObjects inventory;

        PaimonRetainedObjects acceptedInventory(CatalogObjectMembership.Scope scope) {
            var exact = new java.util.HashMap<String, PaimonRetainedObjects.Member>();
            for (var row : receipts) exact.put(row.uri(), inventory.members().get(row.uri()));
            return new PaimonRetainedObjects(scope, exact);
        }

        @Override public Optional<PaimonCatalogProposal> restore() { return Optional.ofNullable(proposal); }
        @Override public void retain(PaimonCatalogProposal p, List<CatalogObjectMembership.Receipt> rows) {
            proposal = p;
            receipts = List.copyOf(rows);
        }
    }
}

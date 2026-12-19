package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.CatalogLoader;
import org.apache.paimon.catalog.CatalogSnapshotCommit;
import org.apache.paimon.catalog.DelegateCatalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonAppendAuthority;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test-only real SDK writer and accepted immutable metadata capture. */
final class PaimonSdkAppendFixture {
    private PaimonSdkAppendFixture() {}

    record AppendRows(java.nio.file.Path scratch, long first, int count, long fileBytes) {}

    static Capture appendRows(FileSystemCatalog catalog, FileStoreTable schema, ObjectLocation location,
            PaimonSharedObjectFileIOTest.Owner fixture, PaimonRetainedPublication.Root root,
            PaimonSnapshotCommitPolicy.Head head, Optional<PaimonAcceptedRequest> previous,
            Optional<PaimonRetainedObjects> members, AppendRows rows) throws Exception {
        String fingerprint = Sha256Digests.sha256Hex("catalog-append-" + rows.first());
        var planned = new PaimonStagedObject.Plan(root, head.revision(), head.snapshotId(), fingerprint);
        var parent = PaimonOriginalAppendParent.from(head, root, root.schemaFingerprint(), previous);
        var journal = new PaimonSharedObjectFileIOTest.StageJournal();
        var capture = new Capture();
        var closure = new PaimonManifestClosure.Budget(16_000_000, 32, 200, 200, 200_000);
        try (var staged = PaimonSharedObjectFileIO.staging(planned, parent, members, journal, location,
                new PaimonSharedObjectFileIOTest.Owner(fixture.storageType(), fixture.store),
                rows.scratch(), rows.fileBytes(), 128 * 1024 * 1024)) {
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
                    assertThat(snapshot.totalRecordCount()).isEqualTo((head.snapshotId() + 1) * rows.count());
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
                try (var writer = PaimonFixedAppendDraftSession.writer(remote, fingerprint, head.snapshotId());
                        var commit = remote.newCommit(fingerprint)) {
                    for (long offset = 0; offset < rows.count(); offset++) {
                        writer.write(GenericRow.of(rows.first() + offset));
                    }
                    commit.withOperation(Snapshot.Operation.WRITE);
                    commit.commit(writer.prepareCommit());
                }
            }
            assertThatThrownBy(() -> staged.newOutputStream(new Path(root.scope().tableRoot() + "/after"), false))
                    .hasMessageContaining("no longer admits");
        }
        return capture;
    }

    static final class Capture implements PaimonAppendAuthority.Preparations {
        private PaimonCatalogProposal proposal;
        private List<CatalogObjectMembership.Receipt> receipts;
        private PaimonRetainedObjects inventory;

        PaimonRetainedObjects acceptedInventory(CatalogObjectMembership.Scope scope) {
            var exact = new java.util.HashMap<String, PaimonRetainedObjects.Member>();
            for (var row : receipts) exact.put(row.uri(), inventory.members().get(row.uri()));
            return new PaimonRetainedObjects(scope, exact);
        }

        PaimonCatalogProposal proposal() { return proposal; }
        List<CatalogObjectMembership.Receipt> receipts() { return receipts; }

        @Override public Optional<PaimonCatalogProposal> restore() { return Optional.ofNullable(proposal); }
        @Override public void retain(PaimonCatalogProposal p, List<CatalogObjectMembership.Receipt> rows) {
            proposal = p;
            receipts = List.copyOf(rows);
        }
    }
}

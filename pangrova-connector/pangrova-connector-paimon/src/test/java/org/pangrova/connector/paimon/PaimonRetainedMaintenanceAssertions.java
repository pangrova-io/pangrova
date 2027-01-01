package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.FileStoreTable;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.source.ExactSourceReadContract;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Original SDK objects behind the independently registered MOW and LOOKUP metadata roles. */
final class PaimonRetainedMaintenanceAssertions {
    private PaimonRetainedMaintenanceAssertions() {}

    static void verifyLookupOriginalVersions(FileStoreTable table, Snapshot snapshot,
            PaimonManifestClosure.LookupMorSelection original, StorageType provider, long logicalRows) throws Exception {
        var fixture = new PaimonSharedObjectFileIOTest.Owner(provider, false);
        var profile = PaimonSharedObjectFileIOTest.location(fixture).profile();
        String tableRoot = (provider == StorageType.S3 ? "s3" : "oss") + "://bucket/root/events";
        var location = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE, provider, tableRoot,
                profile.endpoint(), profile.region(), profile.credentials(), profile.options());
        var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), tableRoot);
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "lookup-stage", 1),
                "tenant", UUID.randomUUID(), "main", "db", "events", scope, snapshot.schemaId(),
                PaimonTableIdentity.schemaFingerprint(table.schema()));
        var exact = new HashMap<String, PaimonRetainedObjects.Member>();
        var rows = new ArrayList<CatalogObjectMembership.Receipt>();
        for (var object : original.completeObjects()) {
            String relative = object.uri().substring(table.location().toString().length() + 1);
            byte[] payload;
            try (var input = table.fileIO().newInputStream(new org.apache.paimon.fs.Path(object.uri()))) {
                payload = input.readAllBytes();
            }
            String version = "sealed-" + Sha256Digests.sha256Hex(relative);
            String uri = tableRoot + "/" + relative;
            String digest = Sha256Digests.sha256Hex(payload);
            fixture.store.replace(relative, version, payload);
            fixture.store.replace(relative, "current", new byte[payload.length]);
            exact.put(uri, new PaimonRetainedObjects.Member(scope.namespaceId(),
                    location.exactRevision(relative, version, payload.length), digest));
            rows.add(new CatalogObjectMembership.Receipt(scope.namespaceId(), uri, version, payload.length, digest));
        }
        var parent = PaimonCatalogAppendSession.head(root, UUID.randomUUID(), snapshot.id() - 1);
        var required = original.completeObjects().stream().map(object -> new CatalogObjectMembership.Required(
                tableRoot + object.uri().substring(table.location().toString().length()), object.expectedBytes()));
        var proof = PaimonSnapshotCommitPolicy.verifySelection(parent, snapshot, required.iterator(), rows.iterator());
        var kind = snapshot.commitKind() == Snapshot.CommitKind.COMPACT
                ? PaimonAcceptedRequestKind.COMPACT : PaimonAcceptedRequestKind.APPEND;
        var marked = PaimonSnapshotCommitPolicy.mark(snapshot, PaimonSnapshotCommitPolicy.properties(
                parent, proof, true));
        var request = new org.apache.paimon.rest.requests.CommitTableRequest(
                root.tableUuid().toString(), table.snapshot(parent.snapshotId()).uuid(), marked, List.of());
        var claim = new PaimonSnapshotCommitPolicy.Claim(snapshot.commitUser(),
                PaimonSnapshotCommitPolicy.requestDigest(request));
        var proposal = PaimonSnapshotCommitPolicy.proposal(parent, claim, proof, request, kind);
        var publication = new PaimonRetainedPublication(root, UUID.randomUUID(), snapshot.id(),
                proposal.fingerprint(), proposal.requestDigest(), proposal.membershipDigest(), rows.size());
        var expected = new TableStatistics(logicalRows,
                original.data().sdkFiles().values().stream().mapToLong(DataFileMeta::fileSize).sum());
        PaimonDynamicStatisticsAssertions.verifyLookup(table, fixture, profile,
                new PaimonAcceptedRequest(publication, proposal, kind), rows, expected);
        assertThat(fixture.store.ranges).isNotEmpty();
        for (var row : rows) {
            if (row.uri().endsWith(".parquet")) {
                assertThat(fixture.store.ranges).noneMatch(range -> range.startsWith(row.version() + ":"));
            }
        }
        verifyQualifiedMaintenanceDeclaration(table, publication, profile, provider, false);
        var head = PaimonCatalogAppendSession.head(root, publication.revision(), publication.snapshot());
        try (var read = PaimonSharedObjectFileIO.retained(tableRoot, location, fixture,
                new PaimonRetainedObjects(scope, exact))) {
            var bound = PaimonRetainedSchema.open(head, root.schemaFingerprint(), snapshot, read,
                    PaimonManifestClosure.Budget.maximum());
            var verified = PaimonSnapshotCommitPolicy.verifyLookupMorOriginal(head, snapshot, bound, read,
                    publication, () -> {});
            if (snapshot.commitKind() == Snapshot.CommitKind.APPEND) {
                var sealed = PaimonLookupMorCompactionInputs.seal(bound.table(), snapshot, verified.selected(),
                        publication, verified.inventory(), 0, 16, 16 * 1024 * 1024L, () -> {});
                assertThat(sealed.publicationRevision()).isEqualTo(publication.revision());
                assertThat(sealed.physicalObjects()).isEqualTo(4);
            } else {
                assertThatThrownBy(() -> PaimonLookupMorCompactionInputs.seal(bound.table(), snapshot,
                        verified.selected(), publication, verified.inventory(), 0, 16, 16 * 1024 * 1024L, () -> {}))
                        .isInstanceOf(java.io.IOException.class).hasMessageContaining("nonempty rewrite group");
            }
            var stale = new PaimonRetainedPublication(root, publication.revision(), publication.snapshot(),
                    publication.fingerprint(), publication.requestSha256(), "e".repeat(64), publication.memberCount());
            assertThatThrownBy(() -> PaimonSnapshotCommitPolicy.verifyLookupMorOriginal(
                    head, snapshot, bound, read, stale, () -> {}))
                    .isInstanceOf(java.io.IOException.class).hasMessageContaining("original DATA, DV");
        }
        assertThat(fixture.store.heads).isZero();
        assertThat(fixture.store.lists).isZero();
    }

    static void verifyQualifiedMaintenanceDeclaration(FileStoreTable table,
            PaimonRetainedPublication publication, org.pangrova.filesystem.api.profile.StorageProfile profile,
            StorageType provider, boolean mow) {
        var root = publication.root();
        assertThat(profile.type()).isEqualTo(provider);
        var selected = PaimonDynamicStatisticsAssertions.selection(table, publication, profile);
        var declaration = selected.declaration();
        var config = declaration.properties();
        var name = new SchemaTableName(root.schema(), root.table());
        var host = PaimonServingCatalog.class.cast(Proxy.newProxyInstance(PaimonServingCatalog.class.getClassLoader(),
                new Class<?>[] {PaimonServingCatalog.class}, (proxy, method, args) -> {
                    if (args != null && args.length > 0
                            && args[0] instanceof org.pangrova.connector.api.session.ConnectorSession) {
                        args = java.util.Arrays.copyOfRange(args, 1, args.length);
                    }
                    if (method.getName().equals("supportsLookupMorRead")) return false;
                    if (!method.getName().equals("select")) throw new AssertionError(method);
                    assertThat(args[0]).isEqualTo(new SourceTableKey(root.tenant(), name));
                    var version = (OptionalLong) args[1];
                    assertThat(version.isEmpty() || version.orElseThrow() == publication.snapshot()).isTrue();
                    return Optional.of(selected);
                }));
        var authority = PaimonCompactionAuthority.class.cast(Proxy.newProxyInstance(
                PaimonCompactionAuthority.class.getClassLoader(), new Class<?>[] {PaimonCompactionAuthority.class},
                (proxy, method, args) -> { throw new AssertionError(method); }));
        var session = new ConnectorSession() {
            @Override public String getUser() { return "maintainer"; }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
            @Override public Optional<String> getCatalog() { return Optional.of(root.deployment().catalog()); }
            @Override public Optional<String> getSchema() { return Optional.of(root.schema()); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", root.tenant()); }
        };
        var denied = new PaimonServingReads(root.deployment().catalog(), config, host, Optional.of(authority),
                ignored -> { throw new AssertionError("Maintenance metadata cannot open storage"); });
        if (!mow) {
            assertThatThrownBy(() -> denied.getTableHandle(session, name)).hasMessageContaining("fixed SDK cohort");
        }
        var admitted = new PaimonServingReads(root.deployment().catalog(), config, host, Optional.of(authority),
                ignored -> { throw new AssertionError("Maintenance metadata cannot open storage"); },
                (candidate, tenant) -> mow && candidate.equals(declaration) && tenant.equals(root.tenant()),
                PaimonCompactionAuthority.DynamicHashQualification.NONE,
                (candidate, source) -> !mow && candidate.equals(declaration) && source.equals(publication),
                Optional.empty());
        var handle = admitted.getTableHandle(session, name);
        assertThat(admitted.getTableIdentity(session, handle).orElseThrow().formatTableUuid())
                .isEqualTo(root.tableUuid().toString());
        var version = PaimonCompactionAuthority.version(publication);
        assertThat(admitted.observeVersion(session, handle)).contains(version);
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "coordinator", 1, version.token());
        assertThat(admitted.requiresQualifiedWorkerCompaction(session, handle)).isTrue();
        assertThat(admitted.compactionMaintenance(session, handle, run)).isPresent();
        var historical = handle.withTimeTravelSnapshot(Long.toString(publication.snapshot()));
        assertThat(admitted.compactionMaintenance(session, historical, run)).isEmpty();
        assertThat(admitted.supportsOriginalSdkInsert(session, handle)).isFalse();
        if (mow) {
            assertThat(denied.compactionMaintenance(session, denied.getTableHandle(session, name), run)).isEmpty();
        } else {
            assertThatThrownBy(() -> admitted.getSplits(ConnectorTransactionHandle.empty(), session, handle,
                    DynamicFilter.ALL, Constraint.EMPTY)).hasMessageContaining("does not authorize ordinary row reads");
        }
    }
}

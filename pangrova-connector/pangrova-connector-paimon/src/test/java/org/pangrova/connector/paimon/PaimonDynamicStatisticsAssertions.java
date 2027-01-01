package org.pangrova.connector.paimon;

import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.PaimonChangelogProducer;

import java.lang.reflect.Proxy;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Route SDK-generated qualified snapshots through the same query owner and metadata port as ANALYZE. */
final class PaimonDynamicStatisticsAssertions implements ConnectorSession, ConnectorQueryAuthority {
    private boolean closed;
    private int permits;
    private boolean ossRead = true;
    private boolean queryIssued = true;
    private boolean qualified = true;
    private boolean lookupRead;
    private boolean revoked;

    @Override public String queryId() { return "dynamic-statistics"; }
    @Override public boolean isClosed() { return closed; }
    @Override public void requireDrained() { assertThat(permits).isZero(); }
    @Override public ConnectorQueryOperation enterOperation() {
        permits++;
        return () -> permits--;
    }
    @Override public String getUser() { return "reader"; }
    @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
    @Override public Optional<String> getSchema() { return Optional.of("db"); }
    @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() {
        return queryIssued ? Optional.of(this) : Optional.empty();
    }

    static void verify(FileStoreTable table, PaimonSharedObjectFileIOTest.Owner fixture, StorageProfile profile,
            PaimonAcceptedRequest request, List<CatalogObjectMembership.Receipt> members, TableStatistics expected) {
        verify(table, fixture, profile, request, members, expected, false);
    }

    static void verifyLookup(FileStoreTable table, PaimonSharedObjectFileIOTest.Owner fixture, StorageProfile profile,
            PaimonAcceptedRequest request, List<CatalogObjectMembership.Receipt> members, TableStatistics expected) {
        verify(table, fixture, profile, request, members, expected, true);
    }

    private static void verify(FileStoreTable table, PaimonSharedObjectFileIOTest.Owner fixture, StorageProfile profile,
            PaimonAcceptedRequest request, List<CatalogObjectMembership.Receipt> members, TableStatistics expected,
            boolean lookup) {
        var publication = request.accepted();
        var root = publication.root();
        var selected = selection(table, publication, profile);
        var declaration = selected.declaration();
        var config = declaration.properties();
        var name = new SchemaTableName(root.schema(), root.table());
        var session = new PaimonDynamicStatisticsAssertions();
        var pin = new AtomicReference<SnapshotPinOwner>();
        var inventory = new java.util.ArrayList<>(members);
        var host = session.catalog(selected, name, pin, request, inventory);
        var denied = new PaimonServingReads("lake", config, host, Optional.empty(), ignored -> {
            throw new AssertionError("No authorized storage read");
        });
        assertThatThrownBy(() -> denied.getTableHandle(session, name)).hasMessageContaining("fixed SDK cohort");
        var reads = new PaimonServingReads("lake", config, host, Optional.empty(),
                route -> new PaimonSharedObjectFileIOTest.Owner(route.type(), fixture.store),
                PaimonCompactionAuthority.MowQualification.NONE,
                (source, candidate) -> !lookup && source.equals(declaration) && candidate.equals(publication),
                (source, candidate) -> lookup && session.qualified && source.equals(declaration)
                        && candidate.equals(publication),
                Optional.empty());
        var handle = reads.getTableHandle(session, name);
        if (lookup) {
            session.queryIssued = false;
            assertThatThrownBy(() -> reads.getTableStatistics(session, handle))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("query authority");
            session.queryIssued = true;
        }
        assertThatThrownBy(() -> reads.getTableStatistics(session, handle))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("admitted query owner");
        reads.beginQuery(session);
        if (lookup && profile.type() == StorageType.OSS) {
            session.ossRead = false;
            assertThatThrownBy(() -> reads.getTableStatistics(session, handle))
                    .hasMessageContaining("qualified original storage reader");
            session.ossRead = true;
        }
        if (lookup) {
            session.qualified = false;
            assertThatThrownBy(() -> reads.getTableStatistics(session, handle)).hasMessageContaining("fixed SDK cohort");
            session.qualified = true;
            session.revoked = true;
            assertThatThrownBy(() -> reads.getTableStatistics(session, handle)).hasMessageContaining("expired pin");
            session.revoked = false;
            assertThat(fixture.store.ranges).isEmpty();
        }
        assertThat(reads.getTableStatistics(session, handle)).isEqualTo(expected);
        assertThat(reads.getTableStatistics(session, handle.withTimeTravelSnapshot(
                Long.toString(publication.snapshot())))).isEqualTo(expected);
        assertThat(pin.get()).isNotNull();
        if (lookup && publication.root().schemaId() == 0 && profile.type() == StorageType.S3) {
            session.verifyLookupRead(reads, handle, name, publication.snapshot());
        }
        inventory.remove(inventory.size() - 1);
        assertThatThrownBy(() -> reads.getTableStatistics(session, handle))
                .hasStackTraceContaining("Paimon retained membership differs from its accepted count");
        session.closed = true;
        reads.cleanupQuery(session);
        assertThat(pin.get()).isNull();
    }

    private void verifyLookupRead(PaimonServingReads reads, ConnectorTableHandle handle,
            SchemaTableName name, long snapshot) {
        var transaction = ConnectorTransactionHandle.empty();
        assertThatThrownBy(() -> reads.getSplits(transaction, this, handle, DynamicFilter.ALL, Constraint.EMPTY))
                .hasMessageContaining("does not authorize ordinary row reads");
        qualified = false;
        lookupRead = true;
        var selected = reads.getTableHandle(this, name).withTimeTravelSnapshot(Long.toString(snapshot));
        assertThat(reads.supportsOriginalSdkInsert(this, handle)).isFalse();
        revoked = true;
        assertThatThrownBy(() -> reads.getSplits(transaction, this, selected, DynamicFilter.ALL, Constraint.EMPTY))
                .hasMessageContaining("expired pin");
        revoked = false;
        var source = reads.getSplits(transaction, this, selected, DynamicFilter.ALL, Constraint.EMPTY);
        try {
            var splits = source.getNextBatch(16);
            assertThat(splits).hasSize(1);
            assertThat(source.isFinished()).isTrue();
            var split = CanonicalConnectorSplit.from(splits.get(0));
            assertThat(ExactSourceReadContract.isPaimonMerge(split)).isTrue();
            assertThat(ExactSourceReadContract.isPaimonMow(split)).isFalse();
            assertThat(split.getSourceSnapshot()).isEqualTo(Long.toString(snapshot));
            assertThat(ExactSourceReadContract.memberRevisions(split)).hasSize(4)
                    .allMatch(revision -> revision.versionId().startsWith("sealed-"));
            var detail = split.getFileDetail().getPaimon();
            assertThat(detail.getDeletionVectorsEnabled()).isTrue();
            assertThat(detail.getChangelogProducer())
                    .isEqualTo(PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_LOOKUP);
            var files = detail.getLsmLevelsList().stream().flatMap(level -> level.getFilesList().stream()).toList();
            assertThat(files).hasSize(3);
            assertThat(files).filteredOn(file -> file.getScan().hasDeletionVector()).singleElement()
                    .satisfies(file -> assertThat(file.getScan().getDeletionVector().getExactRevision()
                            .getVersionId()).startsWith("sealed-"));
        } finally {
            source.close();
        }
        lookupRead = false;
        qualified = true;
    }

    static PaimonServingCatalog.Selected selection(FileStoreTable table,
            org.pangrova.protocol.catalog.PaimonRetainedPublication publication, StorageProfile profile) {
        var root = publication.root();
        var options = new HashMap<>(table.schema().options());
        options.put("path", root.scope().tableRoot());
        String json = JsonSerdeUtil.toJson(table.schema().copy(options));
        String uri = new FileSystemSchemaManager(null, new org.apache.paimon.fs.Path(root.scope().tableRoot()),
                root.branch()).toSchemaPath(table.schema().id()).toString();
        var seed = new PaimonInitialSchema(root.schemaFingerprint(), uri, json, Sha256Digests.sha256Hex(json));
        String scheme = profile.type() == StorageType.S3 ? "s3" : "oss";
        String prefix = "native.storage." + scheme + ".";
        var config = Map.of("warehouse", scheme + "://bucket/root", "type", "meta",
                prefix + "endpoint", profile.endpoint(), prefix + "region", profile.region(),
                prefix + "tls-enabled", "true", prefix + "path-style-access", "false",
                prefix + "access-key", "fixture", prefix + "secret-key", "secret");
        var declaration = new SourceCatalogDeclaration(root.deployment(), "paimon", config, Set.of(root.tenant()));
        return new PaimonServingCatalog.Selected(publication, seed, declaration);
    }

    static void verifyScalar(FileStoreTable table, PaimonSharedObjectFileIOTest.Owner fixture, StorageProfile profile,
            PaimonAcceptedRequest request, List<CatalogObjectMembership.Receipt> members) throws Exception {
        var selected = selection(table, request.accepted(), profile);
        var root = request.accepted().root();
        var name = new SchemaTableName(root.schema(), root.table());
        var session = new PaimonDynamicStatisticsAssertions();
        session.queryIssued = false;
        session.ossRead = false;
        var pin = new AtomicReference<SnapshotPinOwner>();
        var host = session.catalog(selected, name, pin, request, members);
        var reads = new PaimonServingReads("lake", selected.declaration().properties(), host, Optional.empty(),
                route -> new PaimonSharedObjectFileIOTest.Owner(route.type(), fixture.store));
        var binding = reads.bindRead(session, reads.getTableHandle(session, name));
        var index = reads.getScopedIndexSupport(session).orElseThrow();
        assertThat(reads.getRetainedSnapshotPinProvider(session)).isEmpty();
        assertThat(index.getSnapshotAwareMetadata("another", name.table())).isEmpty();
        var snapshots = index.getSnapshotAwareMetadata(name.schema(), name.table()).orElseThrow();
        try (var operation = session.enterOperation()) {
            var files = index.selectedScalarFiles(binding).orElseThrow();
            assertThat(files).hasSize(16);
            assertThat(files.stream().mapToLong(SnapshotDataFile::rowCount).sum()).isEqualTo(512);
            assertThat(snapshots.currentSnapshotFiles().orElseThrow().files()).isEqualTo(files);
            assertThat(pin.get()).isNull();
            var file = files.get(0);
            var changed = new SnapshotDataFile(file.path(), file.rowCount() + 1, file.sizeBytes(), file.format());
            assertThatThrownBy(() -> index.getColumnValueReader(binding, List.of(changed)))
                    .hasMessageContaining("differs from accepted Paimon inventory");
            try (var reader = index.getColumnValueReader(binding, List.of(file)).orElseThrow()) {
                assertThatThrownBy(() -> reader.readColumns(files.get(1).path(), List.of("id")))
                        .hasMessageContaining("Unselected Paimon index file");
                session.revoked = true;
                assertThatThrownBy(() -> reader.readColumns(file.path(), List.of("id")))
                        .hasMessageContaining("expired pin");
                assertThat(pin.get()).isNull();
                session.revoked = false;
                try (var cursor = reader.readColumns(file.path(), List.of("id"))) {
                    assertThat(pin.get()).isNotNull();
                    var keys = new java.util.HashSet<Long>();
                    while (cursor.hasNext()) assertThat(keys.add((Long) cursor.next().get(0))).isTrue();
                    assertThat(keys).hasSize(Math.toIntExact(file.rowCount()));
                    assertThat(cursor.isDrained()).isTrue();
                    assertThat(pin.get()).isNull();
                }
            }
        }
        session.requireDrained();
    }

    private PaimonServingCatalog catalog(PaimonServingCatalog.Selected selected, SchemaTableName name,
            AtomicReference<SnapshotPinOwner> pin, PaimonAcceptedRequest request,
            List<CatalogObjectMembership.Receipt> members) {
        return PaimonServingCatalog.class.cast(Proxy.newProxyInstance(PaimonServingCatalog.class.getClassLoader(),
                new Class<?>[]{PaimonServingCatalog.class}, (proxy, method, args) -> {
                    if (args != null && args.length > 0
                            && args[0] instanceof org.pangrova.connector.api.session.ConnectorSession) {
                        args = java.util.Arrays.copyOfRange(args, 1, args.length);
                    }
                    if (method.getName().equals("select")) {
                        assertThat(args[0]).isEqualTo(new SourceTableKey("tenant", name));
                        var version = (OptionalLong) args[1];
                        assertThat(version.isEmpty() || version.orElseThrow() == selected.publication().snapshot())
                                .isTrue();
                        return Optional.of(selected);
                    }
                    if (method.getName().equals("scalarIndexPins")) {
                        assertThat(args[0]).isEqualTo(selected.publication().root().tenant());
                        return Optional.of(Proxy.newProxyInstance(SnapshotPinProvider.class.getClassLoader(),
                                new Class<?>[]{SnapshotPinProvider.class}, (pins, call, params) -> {
                                    throw new AssertionError("Borrowed reader modified durable pin: " + call);
                                }));
                    }
                    if (method.getName().equals("supportsOssLogicalRead")) return ossRead;
                    if (method.getName().equals("supportsLookupMorRead")) return lookupRead && selected.equals(args[0]);
                    assertThat(args[0]).isEqualTo(selected.publication());
                    if (method.getName().equals("revoke")) {
                        assertThat(pin.getAndSet(null)).isEqualTo(args[1]);
                        return null;
                    }
                    assertThat(permits).isPositive();
                    if (method.getName().equals("pin")) pin.compareAndSet(null, (SnapshotPinOwner) args[1]);
                    assertThat(args[1]).isEqualTo(pin.get()).isNotNull();
                    return switch (method.getName()) {
                        case "pin" -> null;
                        case "validate" -> {
                            if (revoked) throw new SecurityException("expired pin");
                            yield null;
                        }
                        case "acceptedRequest" -> request;
                        case "requireFiles" -> ((List<?>) args[2]).stream()
                                .map(PaimonRetainedFileRead.Candidate.class::cast)
                                .map(candidate -> new PaimonRetainedFileRead(selected.publication(), candidate,
                                        candidate.ordinals().stream().map(Math::toIntExact).map(members::get).toList()))
                                .toList();
                        case "members" -> {
                            int start = Math.toIntExact((Long) args[2]);
                            yield members.subList(start, Math.min(members.size(), start + (Integer) args[3]));
                        }
                        default -> throw new AssertionError(method);
                    };
                }));
    }
}

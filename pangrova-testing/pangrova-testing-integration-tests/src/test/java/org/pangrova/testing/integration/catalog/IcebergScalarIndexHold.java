package org.pangrova.testing.integration.catalog;

import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.iceberg.IcebergConnectorFactory;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.metadata.connector.DefaultConnectorSession;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.persistence.indexing.postgresql.build.JdbcIndexBuildClaimRepository;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;

import javax.sql.DataSource;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Keep two scalar construction attempts alive across the real worker rewrite, then drain independently. */
record IcebergScalarIndexHold(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
        SnapshotPinOwner owner, String token, PhysicalSourceOwner physical) {
    static IcebergScalarIndexHold acquire(DataSource db, IcebergWriteObjectAuthorityIntegrationTest.Fixture first,
            long snapshot, String index, int count) throws Exception {
        var token = Long.toString(snapshot);
        var now = Instant.now();
        var descriptor = new IndexDescriptor(index, index, "lake", "db", "docs", List.of("id"),
                IndexType.HASH, Map.of(), IndexState.BUILDING, null, 0, token, null, now, now, first.plan().tenant());
        var store = store(db);
        store.registerIndexWithBuildAuthority(descriptor, "builder");
        var owner = new SnapshotPinOwner(index, 0, UUID.randomUUID().toString());
        assertThat(new JdbcIndexBuildClaimRepository(db).tryClaim(index, 0, owner.attemptId(), now)).isTrue();
        var connector = open(db, first);
        try {
            var session = session(first);
            var metadata = connector.getMetadata(session);
            var bound = metadata.bindRead(session, metadata.getPhysicalTableHandle(session,
                    new SchemaTableName("db", "docs")));
            var access = metadata.getScopedIndexSupport(session).orElseThrow();
            var physical = access.validateSelectedSourceOwner(bound).orElseThrow();
            var pins = access.getSnapshotPinProvider().orElseThrow();
            assertThat(bound.snapshotId()).hasValue(snapshot);
            assertThat(store.reserveScalarSnapshotPin(descriptor, token, owner, physical, now)).isTrue();
            var other = new PhysicalSourceOwner("0".repeat(64));
            assertThatThrownBy(() -> pins.pinScalarSnapshot("lake", "db", "docs", token, owner, other))
                    .isInstanceOf(IllegalStateException.class);
            pins.pinScalarSnapshot("lake", "db", "docs", token, owner, physical);
            pins.pinScalarSnapshot("lake", "db", "docs", token, owner, physical);
            assertThatThrownBy(() -> pins.unpinScalarSnapshot("lake", "db", "docs", token, owner, physical))
                    .isInstanceOf(IllegalStateException.class);
            var files = access.selectedScalarFiles(bound).orElseThrow();
            assertThat(files).hasSize(count);
            var observed = new java.util.ArrayList<Long>();
            try (var reader = access.getColumnValueReader(bound, files).orElseThrow()) {
                for (var file : files) {
                    try (var rows = reader.readColumns(file.path(), List.of("id"))) {
                        while (rows.hasNext()) observed.add(((Number) rows.next().get(0)).longValue());
                    }
                }
            }
            assertThat(observed).containsExactlyInAnyOrder(7L, 9L);
            return new IcebergScalarIndexHold(db, first, owner, token, physical);
        } finally {
            connector.shutdown();
        }
    }

    void checkBoth(IcebergScalarIndexHold newer) {
        assertThat(tokens())
                .containsExactlyInAnyOrder(token, newer.token());
        checkOwner();
        newer.checkOwner();
    }

    void checkAlone() {
        assertThat(tokens()).containsExactly(token);
        checkOwner();
    }

    private void checkOwner() {
        assertThat(indexPins())
                .containsExactly(new SnapshotPinReference(token, owner));
    }

    void release() {
        var store = store(db);
        var claims = new JdbcIndexBuildClaimRepository(db);
        assertThat(claims.release(owner.indexId(), owner.generation(), owner.attemptId())).isTrue();
        store.dropIndex(owner.indexId(), Instant.now());
        store.markScalarSnapshotPinDrained(owner, token, Instant.now());
        assertThat(store.claimScalarSnapshotPinCleanup(owner, physical, Instant.now())).isPresent();
        pins(provider -> {
            provider.unpinScalarSnapshot("lake", "db", "docs", token, owner, physical);
            return true;
        });
        store.markScalarSnapshotPinReleased(owner, token, physical, Instant.now());
        assertThat(indexPins())
                .isEmpty();
    }

    private List<String> tokens() {
        return pins(provider -> provider.getPinnedSnapshots("lake", "db", "docs"));
    }

    private List<SnapshotPinReference> indexPins() {
        return pins(provider -> provider.getSnapshotPinsForIndex("lake", "db", "docs", owner.indexId()));
    }

    private <T> T pins(Function<SnapshotPinProvider, T> action) {
        var connector = open(db, first);
        try {
            var session = session(first);
            return action.apply(connector.getMetadata(session).getScopedIndexSupport(session).orElseThrow()
                    .getSnapshotPinProvider().orElseThrow());
        } finally {
            connector.shutdown();
        }
    }

    private static JdbcIndexMetadataStore store(DataSource db) {
        return new JdbcIndexMetadataStore(db, TableWriteAuthorityFixture.create()::requireCurrent);
    }

    private static org.pangrova.connector.api.session.ConnectorSession session(
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first) {
        return DefaultConnectorSession.fromSessionContext(new MetadataSessionContext("builder", "lake", "db",
                "UTC", "en", Map.of(), first.plan().tenant(), "", "original-scalar"));
    }

    private static org.pangrova.connector.api.plugin.Connector open(DataSource db,
            IcebergWriteObjectAuthorityIntegrationTest.Fixture first) {
        var context = new ConnectorContext() {
            @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() { return Optional.empty(); }
            @Override public Optional<ManagedSourceCatalog> managedSourceCatalog() {
                return Optional.of(IcebergServingReadFixture.authority(db, first));
            }
        };
        var properties = new HashMap<>(first.declaration().properties());
        properties.put("native.storage.s3.access-key", "fixture");
        properties.put("native.storage.s3.secret-key", "fixture");
        return new IcebergConnectorFactory().create("lake", properties, context);
    }
}

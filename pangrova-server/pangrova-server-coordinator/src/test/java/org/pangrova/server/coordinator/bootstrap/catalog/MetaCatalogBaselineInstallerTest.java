package org.pangrova.server.coordinator.bootstrap.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.coordinator.metadata.MetadataBootstrap;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metadata.cache.TieredMetadataCache;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.VerifiedCoordinatorCatalogBaseline;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogBaselineComplete;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogRecord;
import org.pangrova.protocol.meta.v1.WorkerReadCut;

import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;
import static org.pangrova.server.coordinator.bootstrap.catalog.CatalogInstallationFixtures.descriptor;
import static org.pangrova.server.coordinator.bootstrap.catalog.CatalogInstallationFixtures.exactAccessor;
import static org.pangrova.server.coordinator.bootstrap.catalog.CatalogInstallationFixtures.provider;
import static org.pangrova.server.coordinator.bootstrap.catalog.CatalogInstallationFixtures.record;

final class MetaCatalogBaselineInstallerTest {
    @Test
    void verifiedBaselineInstallsExactCatalogBeforeAndEmptyRosterClearsLocalHandles() throws Exception {
        var descriptor = descriptor();
        byte[] config = CatalogDescriptorMaterializer.encode(descriptor);
        var location = ObjectLocation.forRoot("catalog-config", StorageType.S3, "s3://bucket/private/config",
                "https://fixture.invalid", "region", Map.of(), Map.of());
        var reads = new AtomicInteger();
        var projection = new MetaCatalogDeploymentProjection();
        var cache = new TieredMetadataCache();
        var bootstrap = MetadataBootstrap.verified(projection, d -> new ConnectorCatalogHandle(d, new NoOpConnector()),
                memoryTableStores().maintenance(), Optional.empty(), cache);
        var registry = bootstrap.catalogRegistry();
        try {
            registry.requireDeploymentOwner(projection);
            assertThatThrownBy(() -> registry.requireDeploymentOwner(new MetaCatalogDeploymentProjection()))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(bootstrap.metadataCache()).isSameAs(cache);
            assertThat(registry.tableMaintenance()).isNotNull();
            assertThatThrownBy(registry::tableControl).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(registry::tableStatistics).isInstanceOf(IllegalStateException.class);
            var installer = new MetaCatalogBaselineInstaller(projection, registry, cache, location,
                    provider(exactAccessor(config, reads)));
            var policy = CatalogConfigProviderPolicy.fromConfiguredLocation(location);
            var initial = installer.install(baseline(record(config, location)), policy, 8);
            assertThat(registry.listCatalogNames()).containsExactly(descriptor.name());
            assertThat(projection.getCatalogDescriptor(descriptor.name())).isEmpty();
            assertThat(projection.findCatalogDescriptorRevision(descriptor.name(),
                    descriptor.incarnationId(), descriptor.revision())).isEmpty();
            assertThat(initial.publish()).isTrue();
            assertThat(reads.get()).isEqualTo(2);
            assertThat(projection.getCatalogDescriptor(descriptor.name())).contains(descriptor);
            assertThat(projection.findCatalogDescriptorRevision(descriptor.name(),
                    descriptor.incarnationId(), descriptor.revision())).contains(descriptor);
            assertThat(registry.listCatalogNames()).containsExactly(descriptor.name());
            var removal = installer.install(emptyBaseline(), policy, 8);
            assertThat(registry.listCatalogNames()).isEmpty();
            assertThat(projection.getCatalogDescriptor(descriptor.name())).contains(descriptor);
            assertThat(removal.publish()).isTrue();
            assertThat(projection.getCatalogDescriptor(descriptor.name())).isEmpty();
            assertThat(projection.findCatalogDescriptorRevision(descriptor.name(),
                    descriptor.incarnationId(), descriptor.revision())).contains(descriptor);
            assertThat(registry.listCatalogNames()).isEmpty();
        } finally {
            bootstrap.shutdown();
        }
    }

    @Test
    void projectionOnlyInstallationRequiresPublishedExactVisibleCurrentDescriptor() throws Exception {
        var descriptor = descriptor();
        byte[] config = CatalogDescriptorMaterializer.encode(descriptor);
        var location = ObjectLocation.forRoot("catalog-config", StorageType.S3, "s3://bucket/private/config",
                "https://fixture.invalid", "region", Map.of(), Map.of());
        var policy = CatalogConfigProviderPolicy.fromConfiguredLocation(location);
        var reads = new AtomicInteger();
        var projection = new MetaCatalogDeploymentProjection();
        var source = record(config, location);
        var digest = HexFormat.of().formatHex(source.getDescriptorSha256().toByteArray());
        var exact = new CatalogSnapshot(descriptor.name(), descriptor.incarnationId(), descriptor.revision(),
                digest, descriptor.provider(), descriptor.type().name(), descriptor.state().name(),
                descriptor.deploymentUse().name(), descriptor.allowedTenants());
        var stale = new CatalogSnapshot(exact.name(), exact.incarnationId(), exact.revision(), "ff".repeat(32),
                exact.provider(), exact.catalogType(), exact.catalogState(), exact.deploymentUse(),
                exact.allowedTenants());
        var installer = MetaCatalogBaselineInstaller.forProjection(projection, location,
                provider(exactAccessor(config, reads)));
        var publication = installer.install(baseline(source), policy, 8);
        assertThat(reads).hasValue(2);
        assertThatThrownBy(() -> projection.requireCurrent("tenant-a", List.of(exact)))
                .isInstanceOf(CatalogBackendException.class);
        assertThat(publication.publish()).isTrue();
        projection.requireCurrent("tenant-a", List.of(exact));
        assertThatThrownBy(() -> projection.requireCurrent("tenant-b", List.of(exact)))
                .isInstanceOf(CatalogBackendException.class);
        assertThatThrownBy(() -> projection.requireCurrent("tenant-a", List.of(stale)))
                .isInstanceOf(CatalogBackendException.class);
        assertThat(installer.install(emptyBaseline(), policy, 8).publish()).isTrue();
        assertThat(projection.findCatalogDescriptorRevision(exact.name(), exact.incarnationId(), exact.revision()))
                .contains(descriptor);
        assertThatThrownBy(() -> projection.requireCurrent("tenant-a", List.of(exact)))
                .isInstanceOf(CatalogBackendException.class);
        assertThat(reads).hasValue(2);
    }

    @Test
    void projectionOnlyRouteCannotSkipPolicyOrObjectVerification() throws Exception {
        var config = CatalogDescriptorMaterializer.encode(descriptor());
        var location = ObjectLocation.forRoot("catalog-config", StorageType.S3, "s3://bucket/private/config",
                "https://fixture.invalid", "region", Map.of(), Map.of());
        var policy = CatalogConfigProviderPolicy.fromConfiguredLocation(location);
        var projection = new MetaCatalogDeploymentProjection();
        var baseline = baseline(record(config, location));
        var unconfigured = MetaCatalogBaselineInstaller.forProjection(projection, null, null);
        assertThatThrownBy(() -> unconfigured.install(baseline, policy, 8))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("catalog config provider route");
        var reads = new AtomicInteger();
        var installer = MetaCatalogBaselineInstaller.forProjection(projection, location,
                provider(exactAccessor(config, reads)));
        var other = new CatalogConfigProviderPolicy(StorageType.OSS, policy.scopeSha256(), policy.keyPrefix());
        assertThatThrownBy(() -> installer.install(baseline, other, 8))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("current Meta policy");
        var wrongKey = baseline(record(config, location, "private/config/descriptor"));
        assertThatThrownBy(() -> installer.install(wrongKey, policy, 8))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Catalog config key");
        assertThat(reads).hasValue(0);
        assertThat(projection.listAllCatalogDescriptors()).isEmpty();
    }

    @Test
    void nonEmptyVerifiedBaselineWithoutProvisionedCatalogConfigRouteFailsClosed() throws Exception {
        var descriptor = descriptor();
        byte[] config = CatalogDescriptorMaterializer.encode(descriptor);
        var location = ObjectLocation.forRoot("catalog-config", StorageType.S3, "s3://bucket/private/config",
                "https://fixture.invalid", "region", Map.of(), Map.of());
        var projection = new MetaCatalogDeploymentProjection();
        try (var cache = new TieredMetadataCache()) {
            var registry = new CatalogRegistry(memoryTableStores(), projection,
                    d -> new ConnectorCatalogHandle(d, new NoOpConnector()), null, null);
            registry.initialize();
            try {
                var installer = new MetaCatalogBaselineInstaller(projection, registry, cache, null, null);
                var policy = CatalogConfigProviderPolicy.fromConfiguredLocation(location);
                assertThatThrownBy(() -> installer.install(baseline(record(config, location)), policy, 8))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("catalog config provider route");
                assertThat(projection.listAllCatalogDescriptors()).isEmpty();
                assertThat(registry.listCatalogNames()).isEmpty();
            } finally {
                registry.shutdown();
            }
        }
    }

    @Test
    void foreignPolicyOrDifferentPrivateObjectKeyCannotReachTheProvider() throws Exception {
        byte[] config = CatalogDescriptorMaterializer.encode(descriptor());
        var location = ObjectLocation.forRoot("catalog-config", StorageType.S3, "s3://bucket/private/config",
                "https://fixture.invalid", "region", Map.of(), Map.of());
        var policy = CatalogConfigProviderPolicy.fromConfiguredLocation(location);
        var reads = new AtomicInteger();
        var projection = new MetaCatalogDeploymentProjection();
        try (var cache = new TieredMetadataCache()) {
            var registry = new CatalogRegistry(memoryTableStores(), projection,
                    d -> new ConnectorCatalogHandle(d, new NoOpConnector()), null, null);
            registry.initialize();
            try {
                var installer = new MetaCatalogBaselineInstaller(projection, registry, cache, location,
                        provider(exactAccessor(config, reads)));
                var baseline = baseline(record(config, location));
                for (var foreign : List.of(
                        new CatalogConfigProviderPolicy(StorageType.OSS, policy.scopeSha256(), policy.keyPrefix()),
                        new CatalogConfigProviderPolicy(StorageType.S3, "ab".repeat(32), policy.keyPrefix()),
                        new CatalogConfigProviderPolicy(StorageType.S3, policy.scopeSha256(), "private/other"))) {
                    assertThatThrownBy(() -> installer.install(baseline, foreign, 8))
                            .isInstanceOf(IllegalStateException.class).hasMessageContaining("current Meta policy");
                }
                var wrongKey = baseline(record(config, location, "private/config/descriptor"));
                assertThatThrownBy(() -> installer.install(wrongKey, policy, 8))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("Catalog config key");
                assertThat(reads).hasValue(0);
                assertThat(projection.listAllCatalogDescriptors()).isEmpty();
                assertThat(registry.listCatalogNames()).isEmpty();
            } finally {
                registry.shutdown();
            }
        }
    }

    private static VerifiedCoordinatorCatalogBaseline baseline(CoordinatorCatalogRecord record) throws Exception {
        return baseline(List.of(record));
    }

    private static VerifiedCoordinatorCatalogBaseline emptyBaseline() throws Exception {
        return baseline(List.of());
    }

    private static VerifiedCoordinatorCatalogBaseline baseline(List<CoordinatorCatalogRecord> records)
            throws Exception {
        var constructor = VerifiedCoordinatorCatalogBaseline.class.getDeclaredConstructor(
                WorkerReadCut.class, List.class, CoordinatorCatalogBaselineComplete.class,
                long.class, MetaCallDeadline.class);
        constructor.setAccessible(true);
        return constructor.newInstance(WorkerReadCut.getDefaultInstance(), records,
                CoordinatorCatalogBaselineComplete.getDefaultInstance(), 0L,
                MetaCallDeadline.start(Instant.now().plusSeconds(30), Duration.ofSeconds(30)));
    }

    private static final class NoOpConnector implements Connector {
        @Override public ConnectorMetadata getMetadata(ConnectorSession session) { return new NoOpMetadata(); }
        @Override public ConnectorSplitManager getSplitManager() { throw new UnsupportedOperationException(); }
        @Override public ConnectorPageSourceProvider getPageSourceProvider() {
            throw new UnsupportedOperationException();
        }
    }

    private static final class NoOpMetadata implements ConnectorMetadata {
        @Override public List<String> listSchemaNames(ConnectorSession session) { return List.of(); }
        @Override public void createSchema(ConnectorSession session, String schemaName, Map<String, String> properties) {
            throw new UnsupportedOperationException();
        }
        @Override public Optional<Map<String, String>> schemaProperties(ConnectorSession session, String schemaName) {
            throw new SchemaNotFoundException(schemaName);
        }
        @Override public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schema) {
            return List.of();
        }
        @Override public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName name) {
            return null;
        }
        @Override public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle handle) {
            return null;
        }
        @Override public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session,
                ConnectorTableHandle handle) {
            return Map.of();
        }
        @Override public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle handle) {
            return TableStatistics.UNKNOWN;
        }
    }
}

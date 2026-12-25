package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.enums.RoutePolicy;
import org.pangrova.connector.api.enums.WarehouseRoute;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.filesystem.api.object.ExactObjectReadStream;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.cache.TieredMetadataCache;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.VerifiedCoordinatorCatalogBaseline;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogBaselineComplete;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogRecord;
import org.pangrova.protocol.meta.v1.WorkerReadCut;

import java.io.ByteArrayInputStream;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

final class MetaCatalogBaselineInstallerTest {
    private static final HexFormat HEX = HexFormat.of();
    private static final String RUST_CELL = "0032000000000000000001000000000000000013000001040100086c616b652de59cb000056c616e6365000b"
            + "636174616c6f672d696e6302020100000000000000070002000874656e616e742d610006e7a79fe688b70100"
            + "056c616e63650000000203030201222222222222222222222222222222222222222222222222222222222222"
            + "22220019707269766174652f636f6e6669672f64657363726970746f720011696d6d757461626c652d766572"
            + "73696f6e000000000000002a3333333333333333333333333333333333333333333333333333333333333333"
            + "4444444444444444444444444444444444444444444444444444444444444444555555555555555555555555"
            + "5555555555555555555555555555555555555555277680039b228348f8af89b8198875b1edfe418efd9683af"
            + "2e9e8319dbcb877f";

    @Test
    void verifiedBaselineInstallsExactCatalogBeforeAndEmptyRosterClearsLocalHandles() throws Exception {
        var descriptor = descriptor();
        byte[] config = CatalogDescriptorMaterializer.encode(descriptor);
        var location = ObjectLocation.forRoot("catalog-config", StorageType.S3, "s3://bucket/private/config",
                "https://fixture.invalid", "region", Map.of(), Map.of());
        var reads = new AtomicInteger();
        var projection = new MetaCatalogDeploymentProjection();
        try (var cache = new TieredMetadataCache()) {
            var registry = new CatalogRegistry(memoryTableStores(), projection,
                    d -> new ConnectorCatalogHandle(d, new NoOpConnector()), null, null);
            registry.initialize();
            try {
                var installer = new MetaCatalogBaselineInstaller(projection, registry, cache, location,
                        provider(exactAccessor(config, reads)));
                installer.install(baseline(record(config, location)), 8);
                assertThat(reads.get()).isEqualTo(2);
                assertThat(projection.getCatalogDescriptor(descriptor.name())).contains(descriptor);
                assertThat(projection.findCatalogDescriptorRevision(descriptor.name(),
                        descriptor.incarnationId(), descriptor.revision())).contains(descriptor);
                assertThat(registry.listCatalogNames()).containsExactly(descriptor.name());

                installer.install(emptyBaseline(), 8);
                assertThat(projection.getCatalogDescriptor(descriptor.name())).isEmpty();
                assertThat(projection.findCatalogDescriptorRevision(descriptor.name(),
                        descriptor.incarnationId(), descriptor.revision())).contains(descriptor);
                assertThat(registry.listCatalogNames()).isEmpty();
            } finally {
                registry.shutdown();
            }
        }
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
                assertThatThrownBy(() -> installer.install(baseline(record(config, location)), 8))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("catalog config provider route");
                assertThat(projection.listAllCatalogDescriptors()).isEmpty();
                assertThat(registry.listCatalogNames()).isEmpty();
            } finally {
                registry.shutdown();
            }
        }
    }

    private static CatalogDescriptor descriptor() {
        return new CatalogDescriptor("lake-地", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://bucket/lake", "secret-reference", "env://TEST_ONLY"),
                "original comment", Set.of("tenant-a", "租户"), "catalog-inc", 7, CatalogDeploymentUse.SERVING,
                new ConnectorStorageContract("lance", 2, Map.of(
                        WarehouseRoute.S3, RoutePolicy.REQUIRE_STANDARD_BINDING,
                        WarehouseRoute.OSS, RoutePolicy.REQUIRE_STANDARD_BINDING,
                        WarehouseRoute.OTHER, RoutePolicy.VALIDATE_ONLY)));
    }

    private static CoordinatorCatalogRecord record(byte[] config, ObjectLocation location) throws Exception {
        byte[] raw = HEX.parseHex(RUST_CELL);
        replace(raw, "22".repeat(32), location.revisionScopeSha256());
        int content = replace(raw, "33".repeat(32), Sha256Digests.sha256Hex(config));
        ByteBuffer.wrap(raw, content - Long.BYTES, Long.BYTES).putLong(config.length);
        replace(raw, "44".repeat(32), CatalogDescriptorMaterializer.fingerprint(descriptor()));
        byte[] commitment = digest("PANGROVA-META-CURRENT-CATALOG-DESCRIPTOR-V17\0",
                Arrays.copyOfRange(raw, 25, raw.length - 32));
        byte[] checksum = digest("PANGROVA-META-STORAGE-V1\0", Arrays.copyOf(raw, raw.length - 32));
        System.arraycopy(checksum, 0, raw, raw.length - 32, 32);
        return CoordinatorCatalogRecord.newBuilder().setCatalogName("lake-地")
                .setCatalogIncarnation("catalog-inc").setDescriptorRevision(7)
                .setDescriptorSha256(ByteString.copyFrom(commitment))
                .setCanonicalCatalogCell(ByteString.copyFrom(raw)).build();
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
                MetaCallDeadline.class);
        constructor.setAccessible(true);
        return constructor.newInstance(WorkerReadCut.getDefaultInstance(), records,
                CoordinatorCatalogBaselineComplete.getDefaultInstance(),
                MetaCallDeadline.start(Instant.now().plusSeconds(30), Duration.ofSeconds(30)));
    }

    private static ObjectStoreAccessorProvider provider(ObjectStoreAccessor accessor) {
        return new ObjectStoreAccessorProvider() {
            @Override public StorageType storageType() { return StorageType.S3; }
            @Override public ObjectStoreAccessor accessor(org.pangrova.filesystem.api.profile.StorageProfile profile) {
                return accessor;
            }
            @Override public void close() { }
        };
    }

    private static ObjectStoreAccessor exactAccessor(byte[] config, AtomicInteger reads) {
        return (ObjectStoreAccessor) Proxy.newProxyInstance(ObjectStoreAccessor.class.getClassLoader(),
                new Class<?>[]{ObjectStoreAccessor.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "storageType" -> StorageType.S3;
                    case "supportsExactVersionReads" -> true;
                    case "statReservedRevision" -> {
                        assertThat(args).hasSize(3);
                        assertThat((Duration) args[2]).isPositive();
                        reads.incrementAndGet();
                        yield new FileStat("descriptor", config.length, Instant.now(), null,
                                null, "immutable-version", null, "immutable-version");
                    }
                    case "openRevisionRange" -> {
                        assertThat(args).hasSize(5);
                        assertThat((Duration) args[4]).isPositive();
                        assertThat(args[2]).isEqualTo(0L);
                        assertThat(args[3]).isEqualTo((long) config.length);
                        reads.incrementAndGet();
                        var body = new ByteArrayInputStream(config);
                        yield new ExactObjectReadStream(body, () -> { }, config.length);
                    }
                    default -> throw new AssertionError("Unexpected non-exact provider call: " + method.getName());
                });
    }

    private static int replace(byte[] raw, String prior, String next) {
        byte[] old = HEX.parseHex(prior);
        byte[] replacement = HEX.parseHex(next);
        for (int i = 24; i < raw.length - old.length; i++) {
            if (Arrays.equals(raw, i, i + old.length, old, 0, old.length)) {
                System.arraycopy(replacement, 0, raw, i, old.length);
                return i;
            }
        }
        throw new AssertionError("Rust fixture field absent");
    }

    private static byte[] digest(String domain, byte[] bytes) throws Exception {
        var sha = MessageDigest.getInstance("SHA-256");
        sha.update(domain.getBytes(StandardCharsets.US_ASCII));
        return sha.digest(bytes);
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

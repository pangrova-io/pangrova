package org.pangrova.server.coordinator.bootstrap.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.enums.RoutePolicy;
import org.pangrova.connector.api.enums.WarehouseRoute;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.filesystem.api.object.ExactObjectReadStream;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metastore.client.CatalogCellVerifier;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogRecord;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Original fingerprint materialization test using a typed exact stream.
 * Actual provider SDK TLS and stalled-body cancellation are separate tests.
 */
class CatalogDescriptorMaterializerTest {
    private static final HexFormat HEX = HexFormat.of();
    private static final String RUST_CELL = "0032000000000000000001000000000000000013000001040100086c616b652de59cb000056c616e6365000b"
            + "636174616c6f672d696e6302020100000000000000070002000874656e616e742d610006e7a79fe688b70100"
            + "056c616e63650000000203030201222222222222222222222222222222222222222222222222222222222222"
            + "22220019707269766174652f636f6e6669672f64657363726970746f720011696d6d757461626c652d766572"
            + "73696f6e000000000000002a3333333333333333333333333333333333333333333333333333333333333333"
            + "4444444444444444444444444444444444444444444444444444444444444444555555555555555555555555"
            + "5555555555555555555555555555555555555555277680039b228348f8af89b8198875b1edfe418efd9683af"
            + "2e9e8319dbcb877f";

    private static final String MANAGED_CELL =
            "0032000000000000000009000000000000000013000001080100046c616b65000769636562657267000b696365626572"
            + "672d696e6302020100000000000000010001000874656e616e742d610100076963656265726700000001030302010009"
            + "6e61746976652d6e73012222222222222222222222222222222222222222222222222222222222222222001970726976"
            + "6174652f636f6e6669672f64657363726970746f720011696d6d757461626c652d76657273696f6e000000000000002a"
            + "333333333333333333333333333333333333333333333333333333333333333344444444444444444444444444444444"
            + "444444444444444444444444444444445555555555555555555555555555555555555555555555555555555555555555"
            + "8490a33a0f2e577bf26f51a4c8b655e857d3710118f69b9859a18b4d4b3ce609";
    private static final String EXTERNAL_CELL =
            "0032000000000000000009000000000000000013000000fd0100046c616b65000769636562657267000b696365626572"
            + "672d696e6302020100000000000000010001000874656e616e742d610100076963656265726700000001030302020122"
            + "222222222222222222222222222222222222222222222222222222222222220019707269766174652f636f6e6669672f"
            + "64657363726970746f720011696d6d757461626c652d76657273696f6e000000000000002a3333333333333333333333"
            + "333333333333333333333333333333333333333333444444444444444444444444444444444444444444444444444444"
            + "444444444455555555555555555555555555555555555555555555555555555555555555550aee83e21917bb87c1e94a"
            + "c30426087d70a0057fed1a2052a9f46c3db7c66529";
    private static final ConnectorStorageContract ICEBERG_STORAGE = new ConnectorStorageContract("iceberg", 1,
            Map.of(WarehouseRoute.S3, RoutePolicy.REQUIRE_STANDARD_BINDING,
                    WarehouseRoute.OSS, RoutePolicy.REQUIRE_STANDARD_BINDING,
                    WarehouseRoute.OTHER, RoutePolicy.VALIDATE_ONLY));

    @Test
    void exactOriginalConfigurationFingerprintAndSelectedRouteOnly() throws Exception {
        var descriptor = new CatalogDescriptor("lake-地", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://bucket/lake", "secret-reference", "env://TEST_ONLY"),
                "original comment", Set.of("tenant-a", "租户"), "catalog-inc", 7, CatalogDeploymentUse.SERVING,
                new ConnectorStorageContract("lance", 2, Map.of(WarehouseRoute.S3, RoutePolicy.REQUIRE_STANDARD_BINDING,
                        WarehouseRoute.OSS, RoutePolicy.REQUIRE_STANDARD_BINDING,
                        WarehouseRoute.OTHER, RoutePolicy.VALIDATE_ONLY)));
        byte[] config = CatalogDescriptorMaterializer.encode(descriptor);
        var location = ObjectLocation.forRoot("catalog-config", StorageType.S3, "s3://bucket/private/config",
                "https://fixture.invalid", "region", Map.of(), Map.of());
        String fingerprint = CatalogDescriptorMaterializer.fingerprint(descriptor);
        var current = selected(config, location, fingerprint);
        var reads = new AtomicInteger();
        var closes = new AtomicInteger();
        var charged = new AtomicLong();
        var accessor = exactAccessor(config, reads, closes);
        var cancellation = new ScheduledThreadPoolExecutor(1);
        try {
            var got = CatalogDescriptorMaterializer.load(current, accessor, location, deadline(), cancellation,
                    charged::addAndGet, () -> {});
            assertThat(got).isEqualTo(descriptor);
            assertThat(reads.get()).isEqualTo(2);
            assertThat(closes.get()).isOne();
            assertThat(charged.get()).isEqualTo(config.length);

            assertThatThrownBy(() -> CatalogDescriptorMaterializer.load(
                    selected(config, location, "11".repeat(32)), accessor, location, deadline(), cancellation,
                    charged::addAndGet, () -> {})).isInstanceOf(IOException.class);
            assertThat(reads.get()).isEqualTo(4);
            var foreign = ObjectLocation.forRoot("foreign", StorageType.S3, "s3://bucket/other",
                    "https://fixture.invalid", "region", Map.of(), Map.of());
            assertThatThrownBy(() -> CatalogDescriptorMaterializer.load(current, accessor, foreign, deadline(),
                    cancellation, charged::addAndGet, () -> {})).isInstanceOf(RuntimeException.class);
            assertThat(reads.get()).isEqualTo(4);
            assertThatThrownBy(() -> CatalogDescriptorMaterializer.load(current, accessor, location, deadline(),
                    cancellation, ignored -> { throw new IllegalStateException("quota"); }, () -> {}))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(reads.get()).isEqualTo(4);
            var anotherState = new CatalogDescriptor(descriptor.name(), descriptor.type(), descriptor.provider(),
                    CatalogState.SUSPENDED, descriptor.properties(), descriptor.comment(), descriptor.allowedTenants(),
                    descriptor.incarnationId(), descriptor.revision(), descriptor.deploymentUse(),
                    descriptor.storageContract());
            byte[] changedState = CatalogDescriptorMaterializer.encode(anotherState);
            assertThat(CatalogDescriptorMaterializer.fingerprint(anotherState)).isEqualTo(fingerprint);
            assertThatThrownBy(() -> CatalogDescriptorMaterializer.load(
                    selected(changedState, location, fingerprint), exactAccessor(changedState, reads, closes),
                    location, deadline(), cancellation, charged::addAndGet, () -> {})).isInstanceOf(IOException.class);
            assertThat(reads.get()).isEqualTo(6);
        } finally {
            cancellation.shutdownNow();
        }
    }

    @Test
    void fixedStorageRouteFrameIsCanonicalRegardlessOfOriginalMapIterationAndRejectsOldMap() throws Exception {
        Map<WarehouseRoute, RoutePolicy> routes = new LinkedHashMap<>();
        routes.put(WarehouseRoute.OTHER, RoutePolicy.VALIDATE_ONLY);
        routes.put(WarehouseRoute.OSS, RoutePolicy.REQUIRE_STANDARD_BINDING);
        routes.put(WarehouseRoute.S3, RoutePolicy.REQUIRE_STANDARD_BINDING);
        var first = new CatalogDescriptor("lake-地", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://bucket/lake", "secret-reference", "env://TEST_ONLY"),
                "original comment", Set.of("tenant-a", "租户"), "catalog-inc", 7, CatalogDeploymentUse.SERVING,
                new ConnectorStorageContract("lance", 2, routes));
        Map<WarehouseRoute, RoutePolicy> reversed = new LinkedHashMap<>();
        reversed.put(WarehouseRoute.S3, routes.get(WarehouseRoute.S3));
        reversed.put(WarehouseRoute.OSS, routes.get(WarehouseRoute.OSS));
        reversed.put(WarehouseRoute.OTHER, routes.get(WarehouseRoute.OTHER));
        var second = new CatalogDescriptor(first.name(), first.type(), first.provider(), first.state(),
                first.properties(), first.comment(), first.allowedTenants(), first.incarnationId(), first.revision(),
                first.deploymentUse(), new ConnectorStorageContract("lance", 2, reversed));
        String canonical = "{\"formatVersion\":1,\"catalogName\":\"lake-地\",\"catalogIncarnation\":\"catalog-inc\","
                + "\"descriptorRevision\":7,\"catalogType\":\"CONNECTOR\",\"provider\":\"lance\",\"state\":\"ACTIVE\","
                + "\"deploymentUse\":\"SERVING\",\"allowedTenants\":[\"tenant-a\",\"租户\"],"
                + "\"storageContract\":{\"provider\":\"lance\",\"revision\":2,\"s3\":\"REQUIRE_STANDARD_BINDING\","
                + "\"oss\":\"REQUIRE_STANDARD_BINDING\",\"other\":\"VALIDATE_ONLY\"},"
                + "\"properties\":{\"secret-reference\":\"env://TEST_ONLY\",\"warehouse\":\"s3://bucket/lake\"},"
                + "\"comment\":\"original comment\"}";
        byte[] expected = canonical.getBytes(StandardCharsets.UTF_8);
        assertThat(CatalogDescriptorMaterializer.encode(first)).containsExactly(expected);
        assertThat(CatalogDescriptorMaterializer.encode(second)).containsExactly(expected);
        String old = canonical.replace("\"s3\":\"REQUIRE_STANDARD_BINDING\",\"oss\":\"REQUIRE_STANDARD_BINDING\","
                + "\"other\":\"VALIDATE_ONLY\"", "\"routes\":{\"S3\":\"REQUIRE_STANDARD_BINDING\","
                + "\"OSS\":\"REQUIRE_STANDARD_BINDING\",\"OTHER\":\"VALIDATE_ONLY\"}");
        byte[] oldBytes = old.getBytes(StandardCharsets.UTF_8);
        var location = ObjectLocation.forRoot("catalog-config", StorageType.S3, "s3://bucket/private/config",
                "https://fixture.invalid", "region", Map.of(), Map.of());
        var cancellation = new ScheduledThreadPoolExecutor(1);
        try {
            var current = selected(oldBytes, location, CatalogDescriptorMaterializer.fingerprint(first));
            assertThatThrownBy(() -> CatalogDescriptorMaterializer.load(current,
                    exactAccessor(oldBytes, new AtomicInteger(), new AtomicInteger()), location, deadline(),
                    cancellation, ignored -> {}, () -> {})).isInstanceOf(IOException.class);
        } finally {
            cancellation.shutdownNow();
        }
    }

    @Test
    void ambiguousCatalogAliasesCannotSelectManagedAuthority() {
        assertThat(CatalogDescriptorMaterializer.selectsMetaCatalogType(
                Map.of("type", "meta", "catalog-type", " Meta "))).isTrue();
        assertThat(CatalogDescriptorMaterializer.selectsMetaCatalogType(Map.of("catalog-type", "meta"))).isTrue();
        for (var conflicting : java.util.List.of(
                Map.of("type", "jdbc", "catalog-type", "meta"),
                Map.of("type", "meta", "catalog-type", "rest"),
                Map.of("type", "meta", "catalog-impl", "custom"),
                Map.of("catalog-type", "meta", "type", " "))) {
            assertThatThrownBy(() -> CatalogDescriptorMaterializer.selectsMetaCatalogType(conflicting))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void nativeOwnerAndMetaCatalogTypeMustMatchVerifiedDescriptor() throws Exception {
        var location = ObjectLocation.forRoot("catalog-config", StorageType.S3, "s3://bucket/private/config",
                "https://fixture.invalid", "region", Map.of(), Map.of());
        var managed = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of("type", "meta", "warehouse", "/warehouse/lake"), "", Set.of("tenant-a"),
                "iceberg-inc", 1, CatalogDeploymentUse.SERVING, ICEBERG_STORAGE);
        byte[] config = CatalogDescriptorMaterializer.encode(managed);
        var cancellation = new ScheduledThreadPoolExecutor(1);
        try {
            var current = selectedFromCell(MANAGED_CELL, config, location,
                    CatalogDescriptorMaterializer.fingerprint(managed));
            var loaded = CatalogDescriptorMaterializer.load(current,
                    exactAccessor(config, new AtomicInteger(), new AtomicInteger()), location, deadline(),
                    cancellation, ignored -> {}, () -> {});
            assertThat(loaded).isEqualTo(managed);
            assertThat(current.nativeFormatOwner().orElseThrow().internalMetaManaged()).isTrue();

            var externalConfig = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg",
                    CatalogState.ACTIVE, Map.of("type", "jdbc", "warehouse", "/warehouse/lake",
                            "uri", "jdbc:postgresql://fixture/lake"), "", Set.of("tenant-a"),
                    "iceberg-inc", 1, CatalogDeploymentUse.SERVING, ICEBERG_STORAGE);
            byte[] externalBytes = CatalogDescriptorMaterializer.encode(externalConfig);
            var external = selectedFromCell(EXTERNAL_CELL, externalBytes, location,
                    CatalogDescriptorMaterializer.fingerprint(externalConfig));
            assertThat(CatalogDescriptorMaterializer.load(external,
                    exactAccessor(externalBytes, new AtomicInteger(), new AtomicInteger()), location, deadline(),
                    cancellation, ignored -> {}, () -> {})).isEqualTo(externalConfig);
            assertThat(external.nativeFormatOwner().orElseThrow().internalMetaManaged()).isFalse();

            assertThatThrownBy(() -> CatalogDescriptorMaterializer.load(
                    selectedFromCell(MANAGED_CELL, externalBytes, location,
                            CatalogDescriptorMaterializer.fingerprint(externalConfig)),
                    exactAccessor(externalBytes, new AtomicInteger(), new AtomicInteger()), location, deadline(),
                    cancellation, ignored -> {}, () -> {})).isInstanceOf(IOException.class);
            byte[] managedBytes = CatalogDescriptorMaterializer.encode(managed);
            assertThatThrownBy(() -> CatalogDescriptorMaterializer.load(
                    selectedFromCell(EXTERNAL_CELL, managedBytes, location,
                            CatalogDescriptorMaterializer.fingerprint(managed)),
                    exactAccessor(managedBytes, new AtomicInteger(), new AtomicInteger()), location, deadline(),
                    cancellation, ignored -> {}, () -> {})).isInstanceOf(IOException.class);
        } finally {
            cancellation.shutdownNow();
        }
    }

    private static MetaCallDeadline deadline() {
        return MetaCallDeadline.start(Instant.now().plusSeconds(5), Duration.ofSeconds(5));
    }

    private static ObjectStoreAccessor exactAccessor(byte[] config, AtomicInteger reads, AtomicInteger closes) {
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
                        var body = new ByteArrayInputStream(config) {
                            @Override public void close() {
                                closes.incrementAndGet();
                            }
                        };
                        yield new ExactObjectReadStream(body, closes::incrementAndGet, config.length);
                    }
                    default -> throw new AssertionError("Unexpected non-exact provider call");
                });
    }

    private static CatalogCellVerifier.VerifiedCurrentCatalog selectedFromCell(String cellHex, byte[] config,
            ObjectLocation location, String fingerprint) throws Exception {
        byte[] raw = HEX.parseHex(cellHex);
        replace(raw, "22".repeat(32), location.revisionScopeSha256());
        int content = replace(raw, "33".repeat(32), Sha256Digests.sha256Hex(config));
        ByteBuffer.wrap(raw, content - Long.BYTES, Long.BYTES).putLong(config.length);
        replace(raw, "44".repeat(32), fingerprint);
        byte[] commitment = digest("PANGROVA-META-CURRENT-CATALOG-DESCRIPTOR-V17\0",
                Arrays.copyOfRange(raw, 25, raw.length - 32));
        byte[] checksum = digest("PANGROVA-META-STORAGE-V1\0", Arrays.copyOf(raw, raw.length - 32));
        System.arraycopy(checksum, 0, raw, raw.length - 32, 32);
        return CatalogCellVerifier.verify(CoordinatorCatalogRecord.newBuilder().setCatalogName("lake")
                .setCatalogIncarnation("iceberg-inc").setDescriptorRevision(1)
                .setDescriptorSha256(ByteString.copyFrom(commitment)).setCanonicalCatalogCell(ByteString.copyFrom(raw))
                .build());
    }

    /** Change only test fixture physical ref and original fingerprint. The
     * actual product parser must still check strict complete Rust envelope.
     */
    private static CatalogCellVerifier.VerifiedCurrentCatalog selected(byte[] config, ObjectLocation location,
            String fingerprint) throws Exception {
        byte[] raw = HEX.parseHex(RUST_CELL);
        replace(raw, "22".repeat(32), location.revisionScopeSha256());
        int content = replace(raw, "33".repeat(32), Sha256Digests.sha256Hex(config));
        ByteBuffer.wrap(raw, content - Long.BYTES, Long.BYTES).putLong(config.length);
        replace(raw, "44".repeat(32), fingerprint);
        byte[] commitment = digest("PANGROVA-META-CURRENT-CATALOG-DESCRIPTOR-V17\0",
                Arrays.copyOfRange(raw, 25, raw.length - 32));
        byte[] checksum = digest("PANGROVA-META-STORAGE-V1\0", Arrays.copyOf(raw, raw.length - 32));
        System.arraycopy(checksum, 0, raw, raw.length - 32, 32);
        return CatalogCellVerifier.verify(CoordinatorCatalogRecord.newBuilder().setCatalogName("lake-地")
                .setCatalogIncarnation("catalog-inc").setDescriptorRevision(7)
                .setDescriptorSha256(ByteString.copyFrom(commitment)).setCanonicalCatalogCell(ByteString.copyFrom(raw))
                .build());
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
}

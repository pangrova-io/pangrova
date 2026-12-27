package org.pangrova.server.coordinator.bootstrap.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.enums.RoutePolicy;
import org.pangrova.connector.api.enums.WarehouseRoute;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.filesystem.api.object.ExactObjectReadStream;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metastore.client.CoordinatorMembershipSession.CatalogPublication;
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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Real catalog cells and exact revision access shared with the TLS bootstrap fixture. */
public final class CatalogInstallationFixtures {
    private static final HexFormat HEX = HexFormat.of();
    private static final String RUST_CELL = "0032000000000000000001000000000000000013000001040100086c616b652de59cb000056c616e6365000b"
            + "636174616c6f672d696e6302020100000000000000070002000874656e616e742d610006e7a79fe688b70100"
            + "056c616e63650000000203030201222222222222222222222222222222222222222222222222222222222222"
            + "22220019707269766174652f636f6e6669672f64657363726970746f720011696d6d757461626c652d766572"
            + "73696f6e000000000000002a3333333333333333333333333333333333333333333333333333333333333333"
            + "4444444444444444444444444444444444444444444444444444444444444444555555555555555555555555"
            + "5555555555555555555555555555555555555555277680039b228348f8af89b8198875b1edfe418efd9683af"
            + "2e9e8319dbcb877f";

    private CatalogInstallationFixtures() {}

    public static CatalogPublication prepare(MetaCatalogDeploymentProjection target,
            List<CatalogDescriptor> descriptors, int maximum) {
        return target.prepare(entries(descriptors), maximum);
    }

    static List<MetaCatalogDeploymentProjection.Entry> entries(List<CatalogDescriptor> descriptors) {
        return descriptors.stream().map(value -> new MetaCatalogDeploymentProjection.Entry(value,
                inventoryDigest(value))).toList();
    }

    /** Deterministic ID for the synthetic connector inventory shared by the registry and ACL test peers. */
    public static String inventoryDigest(CatalogDescriptor descriptor) {
        return Sha256Digests.sha256Hex(descriptor.identity().toString());
    }

    public static byte[] encode(CatalogDescriptor descriptor) throws IOException {
        return CatalogDescriptorMaterializer.encode(descriptor);
    }

    public static CatalogDescriptor descriptor() {
        return new CatalogDescriptor("lake-地", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://bucket/lake", "secret-reference", "env://TEST_ONLY"),
                "original comment", Set.of("tenant-a", "租户"), "catalog-inc", 7, CatalogDeploymentUse.SERVING,
                new ConnectorStorageContract("lance", 2, Map.of(
                        WarehouseRoute.S3, RoutePolicy.REQUIRE_STANDARD_BINDING,
                        WarehouseRoute.OSS, RoutePolicy.REQUIRE_STANDARD_BINDING,
                        WarehouseRoute.OTHER, RoutePolicy.VALIDATE_ONLY)));
    }

    public static CoordinatorCatalogRecord record(byte[] config, ObjectLocation location) throws Exception {
        String key = "private/config/" + Sha256Digests.sha256Hex("lake-地") + "/"
                + Sha256Digests.sha256Hex("catalog-inc") + "/7/" + Sha256Digests.sha256Hex(config) + ".json";
        return record(config, location, key);
    }

    static CoordinatorCatalogRecord record(byte[] config, ObjectLocation location, String key)
            throws Exception {
        byte[] original = HEX.parseHex(RUST_CELL);
        byte[] originalKey = "private/config/descriptor".getBytes(StandardCharsets.UTF_8);
        int start = RUST_CELL.indexOf(HEX.formatHex(originalKey)) / 2;
        byte[] selectedKey = key.getBytes(StandardCharsets.UTF_8);
        byte[] raw = ByteBuffer.allocate(original.length - originalKey.length + selectedKey.length)
                .put(original, 0, start - Short.BYTES).putShort((short) selectedKey.length).put(selectedKey)
                .put(original, start + originalKey.length, original.length - start - originalKey.length).array();
        ByteBuffer.wrap(raw).putInt(20, raw.length - 24 - 32);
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

    public static ObjectStoreAccessorProvider provider(ObjectStoreAccessor accessor) {
        return new ObjectStoreAccessorProvider() {
            @Override public StorageType storageType() { return StorageType.S3; }
            @Override public ObjectStoreAccessor accessor(org.pangrova.filesystem.api.profile.StorageProfile profile) {
                return accessor;
            }
            @Override public void close() { }
        };
    }

    public static ObjectStoreAccessor exactAccessor(byte[] config, AtomicInteger reads) {
        return (ObjectStoreAccessor) Proxy.newProxyInstance(ObjectStoreAccessor.class.getClassLoader(),
                new Class<?>[]{ObjectStoreAccessor.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "storageType" -> StorageType.S3;
                    case "supportsExactVersionReads" -> true;
                    case "statReservedRevision" -> {
                        assertThat(args).hasSize(3);
                        assertThat((Duration) args[2]).isPositive();
                        reads.incrementAndGet();
                        var location = (ObjectLocation) args[0];
                        var path = location.requireRevisionPath(StorageType.S3, (ExactObjectRevision) args[1]);
                        yield new FileStat(path, config.length, Instant.now(), null,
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
}

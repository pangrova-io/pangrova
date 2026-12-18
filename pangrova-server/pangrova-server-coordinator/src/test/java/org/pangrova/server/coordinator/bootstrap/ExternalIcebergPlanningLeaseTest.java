package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.persistence.catalog.postgresql.source.JdbcExternalTableMetadata;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExternalIcebergPlanningLeaseTest {
    private static final String ROOT = "oss://bucket/external";
    private static final String TABLE = ROOT + "/table";
    private static final String KEY = "external/table/metadata/v1.json";
    private static final String URI = TABLE + "/metadata/v1.json";
    private static final byte[] BODY = {4, 3, 2, 1};

    @Test
    void readsOnlyTheOriginalVersionAndChargesOneLeaseBudget() throws Exception {
        var location = location();
        var original = receipt(location, KEY, "original-v1");
        var state = new AtomicBoolean(true);
        var fixture = new Provider(original.revision());
        try (var lease = new ExternalIcebergPlanningLease(selected(original), ROOT, location, fixture, 4,
                () -> {
                    if (!state.get()) throw new IllegalStateException("Original query was replaced");
                })) {
            assertThat(lease.read(original, 1, 2)).containsExactly((byte) 3, (byte) 2);
            assertThatThrownBy(() -> lease.read(original, 0, 3)).isInstanceOf(IOException.class);
            assertThatThrownBy(() -> lease.read(receipt(location, KEY, "later-v2"), 0, 1))
                    .isInstanceOf(IOException.class);
            assertThatThrownBy(() -> lease.read(original, Long.MAX_VALUE, 1)).isInstanceOf(IOException.class);
            state.set(false);
            assertThatThrownBy(() -> lease.read(original, 0, 1))
                    .hasMessage("Original query was replaced");
            assertThat(fixture.reads.get()).isEqualTo(1);
            lease.close();
            assertThatThrownBy(() -> lease.read(original, 0, 1)).hasMessageContaining("closed");
        }
        assertThat(fixture.closes.get()).isEqualTo(1);
    }

    @Test
    void rejectsMismatchedProviderIdentityBeforeLendingAnyAccessor() {
        var location = location();
        assertThatThrownBy(() -> receipt(location, "external/table/metadata/other.json", "original-v1"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Invalid external metadata");
        var differentRoute = ObjectLocation.forRoot(JdbcExternalTableMetadata.PROFILE, StorageType.OSS, ROOT,
                "https://oss-cn-shanghai.aliyuncs.com", "cn-shanghai", Map.of(), Map.of("path-style-access", "true"));
        var mismatched = receipt(differentRoute, KEY, "original-v1");
        var fixture = new Provider(mismatched.revision());
        assertThatThrownBy(() -> new ExternalIcebergPlanningLease(
                selected(mismatched), ROOT, location, fixture, 4, () -> {}))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("original OSS route");
        assertThat(fixture.accesses.get()).isZero();
    }

    private static ObjectLocation location() {
        return ObjectLocation.forRoot(JdbcExternalTableMetadata.PROFILE, StorageType.OSS, ROOT,
                "https://oss-cn-hangzhou.aliyuncs.com", "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
    }

    private static MetadataReceipt receipt(ObjectLocation location, String key, String version) {
        return new MetadataReceipt(URI,
                new ExactObjectRevision(StorageType.OSS, location.revisionScopeSha256(), key, version, BODY.length),
                "a".repeat(64));
    }

    private static ExternalIcebergReadSnapshot selected(MetadataReceipt receipt) {
        return new ExternalIcebergReadSnapshot(new SourceCatalogDeployment("lake", "original", 1),
                new SourceTableKey("tenant", new SchemaTableName("db", "table")), "registration",
                UUID.fromString("a823be24-a16f-4f9a-b06c-e7b0252d8761"), TABLE, URI, 11, 2,
                receipt.revision().scopeSha256(), "b".repeat(64), List.of(receipt));
    }

    private static final class Provider implements ObjectStoreAccessorProvider {
        private final ExactObjectRevision expected;
        private final AtomicInteger accesses = new AtomicInteger();
        private final AtomicInteger reads = new AtomicInteger();
        private final AtomicInteger closes = new AtomicInteger();

        private Provider(ExactObjectRevision expected) {
            this.expected = expected;
        }

        @Override public StorageType storageType() { return StorageType.OSS; }

        @Override public ObjectStoreAccessor accessor(StorageProfile profile) {
            accesses.incrementAndGet();
            return (ObjectStoreAccessor) Proxy.newProxyInstance(ObjectStoreAccessor.class.getClassLoader(),
                    new Class<?>[] {ObjectStoreAccessor.class}, (proxy, method, args) -> switch (method.getName()) {
                        case "storageType" -> StorageType.OSS;
                        case "supportsExactVersionReads" -> true;
                        case "openRevisionRange" -> {
                            assertThat(args[1]).isEqualTo(expected);
                            reads.incrementAndGet();
                            int offset = Math.toIntExact((Long) args[2]);
                            int length = Math.toIntExact((Long) args[3]);
                            yield new ByteArrayInputStream(Arrays.copyOfRange(BODY, offset, offset + length));
                        }
                        default -> throw new AssertionError("Unexpected provider operation: " + method.getName());
                    });
        }

        @Override public void close() { closes.incrementAndGet(); }
    }
}

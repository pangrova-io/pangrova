package org.pangrova.filesystem.api.object;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.profile.StorageProfile;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ObjectStoreProvidersTest {
    @Test
    void selectionTransfersOneOwnerAndRetiresOtherProviders() {
        var selected = new Provider(StorageType.S3);
        var other = new Provider(StorageType.OSS);
        try (var actual = ObjectStoreProviders.select(StorageType.S3, List.of(other, selected))) {
            assertThat(actual).isSameAs(selected);
            assertThat(other.closes).isOne();
            assertThat(selected.closes).isZero();
        }
        assertThat(selected.closes).isOne();
    }

    @Test
    void duplicateAndUnavailableProvidersCannotLeaveAnOwnedClient() {
        var first = new Provider(StorageType.S3);
        var second = new Provider(StorageType.S3);
        assertThatThrownBy(() -> ObjectStoreProviders.select(StorageType.S3, List.of(first, second)))
                .hasMessageContaining("Duplicate object store provider");
        assertThat(first.closes).isOne();
        assertThat(second.closes).isOne();
        var other = new Provider(StorageType.OSS);
        assertThatThrownBy(() -> ObjectStoreProviders.select(StorageType.S3, List.of(other)))
                .hasMessageContaining("not installed");
        assertThat(other.closes).isOne();
    }

    @Test
    void explicitCatalogScopeTransfersOnlyTheIndependentOwnerAndClosesDiscovery() {
        var profile = new StorageProfile("catalog", StorageType.S3, "bucket", "warehouse",
                "https://storage.example", "us-east-1", Map.of("access-key-id", "fixture"), Map.of());
        var discovery = new Provider(StorageType.S3);
        var scoped = new Provider(StorageType.S3);
        discovery.explicitOwner = scoped;
        try (var actual = ObjectStoreProviders.explicit(profile, discovery)) {
            assertThat(actual).isSameAs(scoped);
            assertThat(discovery.closes).isOne();
            assertThat(scoped.closes).isZero();
        }
        assertThat(scoped.closes).isOne();
    }

    private static final class Provider implements ObjectStoreAccessorProvider {
        private final StorageType type;
        private int closes;
        private Provider explicitOwner;

        private Provider(StorageType type) { this.type = type; }
        @Override public StorageType storageType() { return type; }
        @Override public ObjectStoreAccessor accessor(StorageProfile profile) {
            throw new AssertionError("Selection must not allocate a storage client");
        }
        @Override public ObjectStoreAccessorProvider openExplicitScope(StorageProfile profile) { return explicitOwner; }
        @Override public void close() { closes++; }
    }
}

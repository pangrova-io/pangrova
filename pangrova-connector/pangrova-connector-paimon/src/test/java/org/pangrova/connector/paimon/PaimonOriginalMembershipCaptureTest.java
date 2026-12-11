package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.source.ExactSourceReadContract;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonOriginalMembershipCaptureTest {
    @Test
    void capturesOriginalCanonicalMembershipAndReusesTheSameProofForBothSdkScopes() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var location = location(provider);
            var scope = scope(location);
            var rows = rows(scope, 8_192);
            String digest = CatalogObjectMembership.retained(scope, rows.iterator()).digest(scope);
            var captured = PaimonRetainedObjects.captureOrdered(scope, rows.size(), digest, location, rows.iterator());
            var general = PaimonCatalogAppendSession.retained(scope, location, rows.iterator());
            assertThat(captured.members()).isEqualTo(general.members());
            assertThat(captured.identityBytes()).isEqualTo(general.identityBytes());
            // Independently open the original read view and its borrowed staging view
            // against the same canonical source; no provider lookup is necessary.
            for (int i = 0; i < 2; i++) {
                captured.requirePublication(scope, rows.size(), digest, location, scope.tableRoot());
                general.requirePublication(scope, rows.size(), digest, location, scope.tableRoot());
            }
            assertThat(captured.members()).hasSize(rows.size());
        }
    }

    static ObjectLocation location(StorageType provider) {
        String scheme = provider == StorageType.S3 ? "s3" : "oss";
        return ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE, provider,
                scheme + "://bucket/warehouse/events", "https://storage.example", "region",
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                provider == StorageType.S3 ? Map.of("path-style-access", "false") : Map.of());
    }

    static CatalogObjectMembership.Scope scope(ObjectLocation location) {
        String scheme = location.profile().type() == StorageType.S3 ? "s3" : "oss";
        return new CatalogObjectMembership.Scope(location.revisionScopeSha256(),
                scheme + "://bucket/warehouse/events");
    }

    static List<CatalogObjectMembership.Receipt> rows(CatalogObjectMembership.Scope scope, int count) {
        return IntStream.range(0, count).mapToObj(index -> new CatalogObjectMembership.Receipt(
                scope.namespaceId(), scope.tableRoot() + "/bucket-0/data-" + (100_000 + index) + ".parquet",
                "fixture-version-" + index, 4_096L, "a".repeat(64))).toList();
    }
}

package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingDatasetStorageAuthorityTest {
    @Test
    void generationOwnershipRequiresExactSchemeBucketAndPathBoundary() {
        var scope = ArtifactStorageAuthority.newBuilder().setRootUri("s3://bucket/warehouse/export/generation")
                .setRequireS3Version(true).build();
        assertThat(TrainingDatasetStorageAuthority.ownsObject(scope,
                "s3://bucket/warehouse/export/generation/object.bin")).isTrue();
        assertThat(TrainingDatasetStorageAuthority.ownsObject(scope,
                "s3://bucket/warehouse/export/generation-other/object.bin")).isFalse();
        assertThat(TrainingDatasetStorageAuthority.ownsObject(scope,
                "s3://other/warehouse/export/generation/object.bin")).isFalse();
        assertThatThrownBy(() -> TrainingDatasetStorageAuthority.ownsObject(scope,
                "s3://bucket/warehouse/export/generation/../other.bin")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void publicationAndReadPageRequireTheSameExactScopedWriteReceipt() {
        var scope = ArtifactStorageAuthority.newBuilder().setRootUri("s3://bucket/warehouse/export/generation")
                .setRequireS3Version(true).build();
        var accepted = new GenerationOutput("object", "s3://bucket/warehouse/export/generation/object.bin",
                "TABULAR_DATA", "work-unit", 0, GenerationOutputScope.WORK_UNIT, 64, 4,
                "a".repeat(64), "", "write-version");
        var unresolved = new GenerationOutput(accepted.objectId(), accepted.opaqueUri(),
                accepted.objectRole(), accepted.sourceObjectId(), accepted.ordinal(), accepted.scope(),
                accepted.sizeBytes(), accepted.rowCount(), accepted.checksumSha256(), "");
        assertThatCode(() -> TrainingDatasetStorageAuthority.requireOutput(scope, accepted)).doesNotThrowAnyException();
        assertThatThrownBy(() -> TrainingDatasetStorageAuthority.requireOutput(scope, unresolved))
                .hasMessageContaining("exact scoped immutable object receipts");
    }

    @Test
    void refusesAmbiguousAndEncodedLocations() {
        for (String value : java.util.List.of("relative/object", "s3://bucket/a%2fb", "s3://bucket/a/../b",
                "s3://bucket/a?versionId=other", "s3://bucket/a#fragment", "file://remote/warehouse", "oss://bucket/a")) {
            assertThatThrownBy(() -> TrainingDatasetStorageAuthority.canonicalRoot(value))
                    .as(value).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(TrainingDatasetStorageAuthority.canonicalRoot("/fixture/warehouse").getScheme()).isEqualTo("file");
    }
    @Test
    void frozenScopeUsesExactCatalogRouteAndExcludesCredentialRotation() {
        var properties = java.util.Map.of("warehouse", "s3://bucket/warehouse",
                "native.storage.s3.endpoint", "https://localhost:9000",
                "native.storage.s3.region", "us-east-1",
                "native.storage.s3.path-style-access", "true",
                "native.storage.s3.tls-enabled", "true");
        var descriptor = new org.pangrova.metadata.api.catalog.CatalogDescriptor("lake",
                org.pangrova.metadata.api.enums.CatalogType.CONNECTOR, "iceberg",
                org.pangrova.metadata.api.enums.CatalogState.ACTIVE, properties, "", java.util.Set.of("tenant"),
                "instance", 1);
        var authority = ArtifactStorageAuthority.newBuilder()
                .setCatalog(org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(descriptor))
                .setRootUri("s3://bucket/warehouse/generation/").setRequireS3Version(true).build();
        var initial = TrainingDatasetStorageAuthority.exactLocation(authority, descriptor, java.util.Map.of());
        var scoped = authority.toBuilder().setExactRevisionScopeSha256(com.google.protobuf.ByteString.copyFrom(
                java.util.HexFormat.of().parseHex(initial.revisionScopeSha256()))).build();
        var rotated = TrainingDatasetStorageAuthority.exactLocation(scoped, descriptor,
                java.util.Map.of("access-key-id", "rotated", "secret-access-key", "fixture"));
        assertThat(rotated.revisionScopeSha256()).isEqualTo(initial.revisionScopeSha256());
        assertThatThrownBy(() -> TrainingDatasetStorageAuthority.exactLocation(scoped.toBuilder()
                .setExactRevisionScopeSha256(com.google.protobuf.ByteString.copyFrom(new byte[32])).build(),
                descriptor, java.util.Map.of())).hasMessageContaining("persisted scope");
    }

}

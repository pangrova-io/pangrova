package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;

import static org.assertj.core.api.Assertions.assertThat;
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
    void refusesAmbiguousAndEncodedLocations() {
        for (String value : java.util.List.of("relative/object", "s3://bucket/a%2fb", "s3://bucket/a/../b",
                "s3://bucket/a?versionId=other", "s3://bucket/a#fragment", "file://remote/warehouse", "oss://bucket/a")) {
            assertThatThrownBy(() -> TrainingDatasetStorageAuthority.canonicalRoot(value))
                    .as(value).isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(TrainingDatasetStorageAuthority.canonicalRoot("/fixture/warehouse").getScheme()).isEqualTo("file");
    }
}

package org.pangrova.coordinator.indexing.ddl;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class GeneratedAnnMeasurementDigestTest {
    private static final String DIGEST = "a".repeat(64);

    @Test
    void remoteMeasurementRequiresCanonicalExactDigest() {
        assertThat(measure(DIGEST, DIGEST).manifestSha256()).isEqualTo(DIGEST);
        assertThatIllegalArgumentException().isThrownBy(() -> measure(DIGEST, "b".repeat(64)));
        assertThatIllegalArgumentException().isThrownBy(() -> measure("not-digest", "not-digest"));
        assertThatIllegalArgumentException().isThrownBy(() -> measure("A".repeat(64), "A".repeat(64)));
    }

    private static GeneratedAnnIndexInputResolver.Measurement measure(String expected, String observed) {
        var artifact = ArtifactBinding.newBuilder().setArtifactId("artifact").setGeneration("generation")
                .setSourceId("source").setSourceSnapshot("snapshot").setReadEpoch(observed)
                .setOriginalGeneratedValuesStorage(ArtifactStorageAuthority.getDefaultInstance()).build();
        return new GeneratedAnnIndexInputResolver.Measurement("tenant", "catalog", DIGEST, "source", "snapshot",
                "target", "artifact", "generation", expected, new ModelSnapshot("model", "incarnation", 1,
                        "deployment", DIGEST), Optional.of(artifact));
    }
}

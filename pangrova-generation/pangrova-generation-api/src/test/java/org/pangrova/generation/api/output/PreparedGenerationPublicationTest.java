package org.pangrova.generation.api.output;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.generation.api.enums.GenerationOutputScope;

import java.util.Locale;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Pure projection of already established test metadata. This does not admit a generation or write object bytes. */
class PreparedGenerationPublicationTest {
    @ParameterizedTest
    @EnumSource(value = StorageType.class, names = {"S3", "OSS"})
    void projectsOriginalVerifiedRevisionAndPreservesEveryOutputField(StorageType provider) {
        String digest = Sha256Digests.sha256Hex("fixture artifact content");
        String scope = "a".repeat(64);
        String key = "root/objects/prepared.bin";
        String uri = provider.name().toLowerCase(Locale.ROOT) + "://fixture/" + key;
        var target = new ExactObjectRevision.Target(provider, scope, key, 123);
        var metadata = new GenerationOutput("object", uri, "TABULAR_DATA", "work", 7,
                GenerationOutputScope.WORK_UNIT, target.sizeBytes(), 3, digest, "fixture-key", "");
        var prepared = new GenerationOutput.PreparedPublication(metadata, target);
        // Synthetic receipt values for the pure projection only; no provider or owner is activated.
        var original = target.acknowledged("original-version");
        var verified = prepared.projectVerified(original, digest);
        String s3Version = provider == StorageType.S3 ? original.versionId() : "";
        assertThat(verified).isEqualTo(new GenerationOutput("object", uri, "TABULAR_DATA", "work", 7,
                GenerationOutputScope.WORK_UNIT, target.sizeBytes(), 3, digest, "fixture-key", s3Version,
                Optional.of(original)));
        assertThat(prepared.projectVerified(original, digest)).isEqualTo(verified);
        assertThat(metadata.exactRevision()).isEmpty();
        assertThat(metadata.s3VersionId()).isEmpty();
    }
}

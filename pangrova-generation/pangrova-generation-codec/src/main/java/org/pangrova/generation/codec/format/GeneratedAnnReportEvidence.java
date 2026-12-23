package org.pangrova.generation.codec.format;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.dependency.GenerationDependency;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.dependency.GenerationDependencySet.GeneratedVectorPublication;
import org.pangrova.protocol.v2.ArtifactWriteBinding;

import java.util.Optional;
import org.pangrova.protocol.v2.ArtifactWorkReport;

/** Verifies actual Native generated ANN evidence against the original page and generated manifest. */
public final class GeneratedAnnReportEvidence {
    private GeneratedAnnReportEvidence() {}

    /** Shared by live validation, fenced completion replay and final publication. */
    public static Optional<GeneratedVectorPublication> publication(ArtifactWriteBinding output) {
        if (output.getDependenciesList().stream().noneMatch(value -> value.getKind().startsWith("GENERATED_VECTOR_"))) {
            return Optional.empty();
        }
        if (!"VECTOR_INDEX".equals(output.getArtifactType())) {
            throw new IllegalArgumentException("Generated ANN dependencies require the original vector index output");
        }

        return GenerationDependencySet.of(output.getDependenciesList().stream().map(value ->
                        new GenerationDependency(value.getKind(), value.getId(), value.getVersion())).toList())
                .nativeGeneratedVectorIdentity(output.getSourceId(), output.getSourceSnapshot())
                .map(GenerationDependencySet.NativeGeneratedVectorIdentity::publication);
    }

    /** An original index report is replayed only under its frozen job and exact immutable provider receipts. */
    static void requireFrozen(ArtifactWorkReport work, ArtifactWriteBinding original) {
        var expected = publication(original);
        if (expected.isEmpty()) {
            if (work.hasGeneratedAnnConsumption()) {
                throw new IllegalArgumentException("Physical Native index must not emit generated ANN proof");
            }
            return;
        }
        if (work.getOutputsCount() != 3) {
            throw new IllegalArgumentException("Generated ANN report lacks its exact original outputs");
        }
        require(work, expected.orElseThrow(), work.getOutputs(0).getSourceObjectId());
    }

    /** Requires the admitted source object and complete Native output coverage. */
    public static void require(ArtifactWorkReport work, GeneratedVectorPublication publication, String sourceObjectId) {
        var proof = work.getGeneratedAnnConsumption();
        if (!work.hasGeneratedAnnConsumption() || !proof.getSourceObjectId().equals(sourceObjectId)
                || !Sha256Digests.equalSha256(proof.getInputManifestSha256(), publication.manifestSha256())
                || proof.getInputBindingSha256().size() != 32 || proof.getConsumedRowsSha256().size() != 32
                || proof.getConsumedRows() <= 0 || work.getOutputsCount() != 3
                || work.getOutputsList().stream().anyMatch(output -> !sourceObjectId.equals(output.getSourceObjectId())
                        || output.getRowCount() != proof.getConsumedRows())) {
            throw new IllegalArgumentException("Generated ANN report lacks exact complete consumed rows");
        }
    }
}

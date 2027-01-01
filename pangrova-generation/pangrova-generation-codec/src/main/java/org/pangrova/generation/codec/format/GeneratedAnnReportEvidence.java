package org.pangrova.generation.codec.format;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.dependency.GenerationDependency;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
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

    /** Confirms live source identity with the original generated and index split in the existing wire codec. */
    public static void requireQuerySplit(byte[] indexedBytes, byte[] generatedBytes, String deployment,
            String requestedDeployment, String requestedSplit) {
        try {
            var stored = org.pangrova.protocol.v2.DataSplit.parseFrom(indexedBytes);
            var original = org.pangrova.protocol.v2.DataSplit.parseFrom(generatedBytes);
            if (!stored.hasCatalog()
                    || original.hasCatalog() && !stored.getCatalog().equals(original.getCatalog())
                    || !Sha256Digests.equalSha256(deployment, requestedDeployment)
                    || !Sha256Digests.matchesSha256(stored.getCatalog().toByteArray(), deployment)
                    || !stored.toBuilder().clearCatalog().build().equals(original.toBuilder().clearCatalog().build())
                    || !org.pangrova.protocol.source.DataSplitProtoCodec.requireStableSplitId(stored)
                            .equals(requestedSplit)) {
                throw new IllegalStateException("Generated ANN query differs from its original physical split");
            }
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Generated ANN original physical split is malformed", malformed);
        }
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
    /** Verifies the actual single frozen embedding binding of the original generated publisher. */
    public static boolean usesOriginalModel(GenerationDispatchSpec original,
            String modelName, String deploymentVersion, String modelSignature) {
        if (original.stageGraph().stages().size() != 1) return false;
        try {
            var stage = original.stageGraph().requireStage(0);
            var invoked = org.pangrova.protocol.v2.OperatorBindingSet.parseFrom(stage.bindingSetBytes())
                    .getBindingsList().stream().filter(org.pangrova.protocol.v2.OperatorBinding::hasModel).toList();
            if (invoked.size() != 1) return false;
            var binding = invoked.get(0);
            var ref = binding.getModel().getModel();
            return org.pangrova.protocol.capability.CapabilityIdentities.matches(binding.getCapability(),
                    org.pangrova.protocol.capability.BuiltInCapabilityCatalog.aiEmbeddingPlanRef())
                    && modelName.equals(ref.getId()) && deploymentVersion.equals(ref.getVersion())
                    && Sha256Digests.equalSha256(modelSignature,
                            java.util.HexFormat.of().formatHex(ref.getSignatureSha256().toByteArray()));
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Generated ANN producer has malformed frozen bindings", malformed);
        }
    }

}

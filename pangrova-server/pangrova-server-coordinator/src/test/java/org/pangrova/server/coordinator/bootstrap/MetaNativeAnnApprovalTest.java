package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.dependency.GenerationDependencySet.GeneratedVectorPublication;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeGeneratedVectorIdentity;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.catalog.NativeAnnTaskEvidence;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactDependency;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaNativeAnnApprovalTest {
    private static final String SOURCE = "lake.public.docs";
    private static final String SNAPSHOT = "411";
    private static final NativeSourceIdentity OWNER = new NativeSourceIdentity("selected", "a".repeat(64));
    private static final GenerationDependencySet PHYSICAL =
            GenerationDependencySet.nativeSourceSnapshot(SOURCE, SNAPSHOT, OWNER);

    @Test
    void physicalAndGeneratedTasksBothUseTheIndependentlyApprovedAnnPath() {
        for (var original : java.util.List.of(PHYSICAL, generated("c"))) {
            var artifact = binding(original);
            var task = TaskRequest.newBuilder().addOperatorBindings(OperatorBinding.newBuilder()
                    .setCapability(BuiltInCapabilityCatalog.hnswRetrievalPlanRef()).addArtifacts(artifact)).build();
            assertThat(NativeAnnTaskEvidence.candidate(task)).isTrue();
            MetaNativeAnnApproval.requireOriginalDependencies(original, artifact, "embedding");
        }
    }

    @Test
    void rejectsChangedPublicationModelTargetAndPhysicalSubstitution() {
        var original = generated("c");
        var served = binding(original);
        assertThatThrownBy(() -> MetaNativeAnnApproval.requireOriginalDependencies(
                original, served, "other")).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> MetaNativeAnnApproval.requireOriginalDependencies(
                PHYSICAL, served, "embedding")).isInstanceOf(SecurityException.class);
        for (var changed : java.util.List.of(binding(PHYSICAL), binding(generated("d")),
                served.toBuilder().removeDependencies(0).build(),
                served.toBuilder().clearDependencySetChecksum().build(),
                served.toBuilder().setSourceSnapshot("412").build())) {
            assertThatThrownBy(() -> MetaNativeAnnApproval.requireOriginalDependencies(
                    original, changed, "embedding")).isInstanceOf(SecurityException.class);
        }
    }

    private static GenerationDependencySet generated(String model) {
        var publication = new GeneratedVectorPublication("generated", "b".repeat(64), "e".repeat(64),
                "embedding", "f".repeat(64), "1".repeat(64), model.repeat(64), "2".repeat(64));
        return GenerationDependencySet.nativeGeneratedVectorSourceSnapshot(SOURCE, SNAPSHOT,
                new NativeGeneratedVectorIdentity(OWNER, publication));
    }

    private static ArtifactBinding binding(GenerationDependencySet deps) {
        var artifact = ArtifactBinding.newBuilder().setSourceId(SOURCE).setSourceSnapshot(SNAPSHOT)
                .setArtifactType("VECTOR_INDEX").setDependencySetChecksum(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(deps.sha256()))));
        artifact.getOriginalIndexStorageBuilder();
        deps.dependencies().forEach(d -> artifact.addDependencies(ArtifactDependency.newBuilder()
                .setKind(d.kind()).setId(d.id()).setVersion(d.version())));
        return artifact.build();
    }
}

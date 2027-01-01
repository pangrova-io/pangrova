package org.pangrova.ai.control.model;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.api.model.AiModelCatalogDescriptor;
import org.pangrova.ai.api.model.AiModelKind;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.CapabilityLimits;
import org.pangrova.protocol.v2.ModelAvailability;
import org.pangrova.protocol.v2.ModelCapabilityContract;
import org.pangrova.protocol.v2.VersionedRef;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AiModelExecutionAdmissionTest {

    @Test
    void bindsAndRequiresExactWorkerGenerationDeployment() {
        var descriptor = descriptor(AiModelKind.AI_COMPLETE, 1024, 0);
        var availability = availability(AiModelKind.AI_COMPLETE, "model-v7", 1, 1024, 0, 32);

        var bound = AiModelExecutionAdmission.bind(descriptor, availability);

        assertThat(bound.kind()).isEqualTo(AiModelKind.AI_COMPLETE);
        assertThat(bound.deploymentVersion()).isEqualTo("model-v7");
        assertThat(bound.deploymentSignatureSha256()).isEqualTo("01" + "00".repeat(31));
        AiModelExecutionAdmission.requireCompatible(bound, availability);
    }

    @Test
    void rejectsUnboundOrChangedDeploymentIdentityAndKindCapabilityDrift() {
        assertThatThrownBy(() -> AiModelExecutionAdmission.requireCompatible(
                descriptor(AiModelKind.AI_COMPLETE, 1024, 0),
                availability(AiModelKind.AI_COMPLETE, "model-v7", 1, 1024, 0, 32)))
                .isInstanceOf(PangrovaException.class)
                .hasMessageContaining("not bound");

        var bound = AiModelExecutionAdmission.bind(
                descriptor(AiModelKind.AI_COMPLETE, 1024, 0),
                availability(AiModelKind.AI_COMPLETE, "model-v7", 1, 1024, 0, 32));
        assertThatThrownBy(() -> AiModelExecutionAdmission.requireCompatible(
                bound, availability(AiModelKind.AI_COMPLETE, "model-v8", 2, 1024, 0, 32)))
                .isInstanceOf(PangrovaException.class)
                .hasMessageContaining("does not match catalog revision");
        assertThatThrownBy(() -> AiModelExecutionAdmission.bind(
                descriptor(AiModelKind.AI_COMPLETE, 1024, 0),
                availability(AiModelKind.MULTIMODAL, "model-v7", 1, 1024, 0, 32)))
                .isInstanceOf(PangrovaException.class)
                .hasMessageContaining("generation output");
        assertThatThrownBy(() -> AiModelExecutionAdmission.capability(AiModelKind.EMBEDDING))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("EMBEDDING MODEL");
    }

    @Test
    void rejectsOutputTokenMediaAndBatchDrift() {
        var complete = descriptor(AiModelKind.AI_COMPLETE, 1024, 0);
        assertThatThrownBy(() -> AiModelExecutionAdmission.bind(
                complete, availability(AiModelKind.AI_COMPLETE, "model-v7", 1, 2048, 0, 32)))
                .isInstanceOf(PangrovaException.class)
                .hasMessageContaining("max output tokens");
        assertThatThrownBy(() -> AiModelExecutionAdmission.bind(
                complete, availability(AiModelKind.AI_COMPLETE, "model-v7", 1, 1024, 0, 64)))
                .isInstanceOf(PangrovaException.class)
                .hasMessageContaining("max batch size");

        var multimodal = descriptor(AiModelKind.MULTIMODAL, 1024, 4096);
        assertThatThrownBy(() -> AiModelExecutionAdmission.bind(
                multimodal, availability(AiModelKind.MULTIMODAL, "model-v7", 1, 1024, 2048, 32)))
                .isInstanceOf(PangrovaException.class)
                .hasMessageContaining("max media bytes");
    }

    private static AiModelCatalogDescriptor descriptor(
            AiModelKind kind, int maxOutputTokens, long maxMediaBytes) {
        return new AiModelCatalogDescriptor(
                "catalog.chat", kind,
                new AiModelCatalogDescriptor.ProviderRoute(
                        "openai-compatible", "https://example.test/v1", "vault://key"),
                new AiModelCatalogDescriptor.GenerationContract(
                        "upstream-model", List.of("text-generation"),
                        maxOutputTokens, maxMediaBytes),
                new AiModelCatalogDescriptor.ServingLimits(32, 100),
                0,
                AiModelCatalogDescriptor.DeploymentFence.unbound());
    }

    private static ModelAvailability availability(
            AiModelKind kind, String version, int signatureMarker,
            long maxOutputTokens, long maxMediaBytes, int maxBatchSize) {
        byte[] signature = new byte[32];
        signature[0] = (byte) signatureMarker;
        var capability = AiModelExecutionAdmission.capability(kind);
        return ModelAvailability.newBuilder()
                .setModel(VersionedRef.newBuilder()
                        .setId("catalog.chat")
                        .setVersion(version)
                        .setSignatureSha256(ByteString.copyFrom(signature)))
                .addCapabilityContracts(ModelCapabilityContract.newBuilder()
                        .setCapability(capability)
                        .setBindingContractSha256(ByteString.copyFromUtf8("b".repeat(32))))
                .setLimits(CapabilityLimits.newBuilder()
                        .setMaxBatchItems(maxBatchSize)
                        .setMaxInputTokens(8_192)
                        .setMaxOutputTokens(maxOutputTokens)
                        .setMaxMediaBytes(maxMediaBytes)
                        .setMaxConcurrency(4)
                        .setMaxProviderItemsPerTask(100)
                        .setMaxProviderAttemptsPerTask(100)
                        .setMaxRequestBytes(1_048_576)
                        .setMaxResponseBytes(2_097_152))
                .build();
    }
}

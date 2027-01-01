package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.api.model.AiModelCatalogDescriptor;
import org.pangrova.ai.api.model.AiModelKind;
import org.pangrova.ai.control.exception.VersionConflictException;
import org.pangrova.ai.control.model.AiModelRevision;
import org.pangrova.ai.control.model.AiModelUpdateRequest;
import org.pangrova.protocol.meta.v1.ModelKind;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaAiModelRegistryTest {
    private static final UUID ID = UUID.fromString("99b102a4-ea04-4419-b90c-6490b1b0130f");
    private static final List<String> CAPABILITIES = List.of("json-output", "text-generation");

    private static AiModelCatalogDescriptor descriptor(AiModelKind kind, String provider, String model,
            List<String> capabilities, long mediaBytes, int version, String fenceVersion) {
        return new AiModelCatalogDescriptor("chat", kind,
                new AiModelCatalogDescriptor.ProviderRoute(provider, "https://models.invalid", "env://AI_KEY"),
                new AiModelCatalogDescriptor.GenerationContract(model, capabilities, 1024, mediaBytes),
                new AiModelCatalogDescriptor.ServingLimits(8, 20), version,
                fenceVersion.isEmpty() ? AiModelCatalogDescriptor.DeploymentFence.unbound()
                        : new AiModelCatalogDescriptor.DeploymentFence(fenceVersion, "ab".repeat(32)));
    }

    @Test
    void preservesKindContractLimitsAndExactDeploymentAcrossCreateAndAlter() {
        for (var kind : List.of(AiModelKind.AI_COMPLETE, AiModelKind.MULTIMODAL)) {
            long media = kind == AiModelKind.MULTIMODAL ? 4096L : 0L;
            var expected = descriptor(kind, "provider", "upstream-model", CAPABILITIES, media, 3, "v3");
            var row = MetaAiModelRegistry.encode("tenant", expected, ID);
            assertThat(row.getTenant()).isEqualTo("tenant");
            assertThat(row.getKind()).isEqualTo(MetaAiModelRegistry.protoKind(kind));
            var target = MetaAiModelRegistry.decode(row);
            assertThat(target.descriptor()).isEqualTo(expected);
            assertThat(target.incarnationId()).isEqualTo(ID.toString());
        }
    }

    @Test
    void rejectsInvalidPublicationDescriptorsBeforeEncounteringMeta() {
        var complete = descriptor(AiModelKind.AI_COMPLETE, "provider", "model", CAPABILITIES, 0, 0, "v1");
        assertThatThrownBy(() -> MetaAiModelRegistry.encode("tenant",
                descriptor(AiModelKind.AI_COMPLETE, "provider", "model", CAPABILITIES, 0, 0, ""), ID))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("deployment fence");
        assertThatThrownBy(() -> MetaAiModelRegistry.encode("tenant",
                new AiModelCatalogDescriptor("chat", AiModelKind.AI_COMPLETE,
                        new AiModelCatalogDescriptor.ProviderRoute("provider", "https://models.invalid", "literal"),
                        complete.contract(), complete.limits(), 0,
                        new AiModelCatalogDescriptor.DeploymentFence("v1", "ab".repeat(32))), ID))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("scheme");
        assertThatThrownBy(() -> MetaAiModelRegistry.encode("tenant", complete, new UUID(0, 0)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("incarnation");
        assertThatThrownBy(() -> new AiModelCatalogDescriptor("chat", AiModelKind.EMBEDDING,
                complete.route(), complete.contract(), complete.limits(), 0, complete.deployment()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AiModelCatalogDescriptor("chat", AiModelKind.MULTIMODAL,
                complete.route(), complete.contract(), complete.limits(), 0, complete.deployment()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("maxMediaBytes");
        assertThatThrownBy(() -> new AiModelCatalogDescriptor("chat", AiModelKind.AI_COMPLETE,
                complete.route(), new AiModelCatalogDescriptor.GenerationContract(
                        "model", List.of("text-generation", "json-output"), 1024, 0),
                complete.limits(), 0, complete.deployment()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("canonically ordered");
    }

    @Test
    void refusesForeignKindAndInvalidDecodedRows() {
        var row = MetaAiModelRegistry.encode("tenant",
                descriptor(AiModelKind.AI_COMPLETE, "provider", "model", CAPABILITIES, 0, 0, "v1"), ID);
        assertThatThrownBy(() -> MetaAiModelRegistry.decode(row.toBuilder()
                .setKind(ModelKind.MODEL_KIND_EMBEDDING).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MetaAiModelRegistry.decode(row.toBuilder()
                .setIncarnation(com.google.protobuf.ByteString.copyFrom(new byte[4])).build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("incarnation");
        assertThatThrownBy(() -> MetaAiModelRegistry.decode(row.toBuilder()
                .clearCapabilities().addCapabilities("text-generation").addCapabilities("json-output").build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MetaAiModelRegistry.decode(row.toBuilder()
                .setMaxMediaBytes(4096L).build()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void alterIncrementsConfigVersionAndPreservesIdentity() {
        var current = descriptor(AiModelKind.AI_COMPLETE, "provider", "model", CAPABILITIES, 0, 3, "v3");
        var update = new AiModelUpdateRequest(Optional.of("https://models-v4.invalid"),
                Optional.empty(), Optional.of(16), Optional.empty());
        var requested = AiModelRevision.applyUpdate(current, update);
        assertThat(requested.version()).isEqualTo(4);
        var replacement = new AiModelCatalogDescriptor(requested.name(), requested.kind(),
                requested.route(), requested.contract(), requested.limits(), requested.version(),
                new AiModelCatalogDescriptor.DeploymentFence("v4", "cd".repeat(32)));
        AiModelRevision.requireValidReplacement(current.name(), current, replacement, 3);
        assertThat(replacement.kind()).isEqualTo(AiModelKind.AI_COMPLETE);
        assertThat(replacement.maxBatchSize()).isEqualTo(16);

        assertThatThrownBy(() -> AiModelRevision.requireValidReplacement(
                current.name(), current, replacement, 2))
                .isInstanceOf(VersionConflictException.class);
        var foreignProvider = descriptor(AiModelKind.AI_COMPLETE, "other", "model",
                CAPABILITIES, 0, 4, "v4");
        assertThatThrownBy(() -> AiModelRevision.requireValidReplacement(
                current.name(), current, foreignProvider, 3))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("provider");
        var foreignContract = descriptor(AiModelKind.AI_COMPLETE, "provider", "other-model",
                CAPABILITIES, 0, 4, "v4");
        assertThatThrownBy(() -> AiModelRevision.requireValidReplacement(
                current.name(), current, foreignContract, 3))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("provider");
        var foreignKind = descriptor(AiModelKind.MULTIMODAL, "provider", "model",
                CAPABILITIES, 4096, 4, "v4");
        assertThatThrownBy(() -> AiModelRevision.requireValidReplacement(
                current.name(), current, foreignKind, 3))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("kind");
        var unbound = descriptor(AiModelKind.AI_COMPLETE, "provider", "model",
                CAPABILITIES, 0, 4, "");
        assertThatThrownBy(() -> AiModelRevision.requireValidReplacement(
                current.name(), current, unbound, 3))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("deployment");
    }
}

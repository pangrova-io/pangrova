package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.api.embedding.EmbeddingModelDescriptor;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaEmbeddingRegistryTest {
    private static final UUID ID = UUID.fromString("99b102a4-ea04-4419-b90c-6490b1b0130f");

    private static EmbeddingModelDescriptor model(String reference, EmbeddingModelDescriptor.DeploymentFence fence) {
        return new EmbeddingModelDescriptor("vec",
                new EmbeddingModelDescriptor.ProviderRoute("provider", "https://models.invalid", reference),
                new EmbeddingModelDescriptor.EmbeddingContract(16, "query: ", "document: "),
                new EmbeddingModelDescriptor.ServingLimits(32, 4), 3, fence);
    }

    @Test
    void preservesTheExactDeploymentAndAlterIncarnation() {
        var fence = new EmbeddingModelDescriptor.DeploymentFence("one", "ab".repeat(32));
        var expected = model("env://MODEL_TOKEN", fence);
        var row = MetaEmbeddingRegistry.encode("tenant", expected, ID);
        assertThat(row.getTenant()).isEqualTo("tenant");
        var target = MetaEmbeddingRegistry.decode(row);
        assertThat(target.descriptor()).isEqualTo(expected);
        assertThat(target.incarnationId()).isEqualTo(ID.toString());
    }

    @Test
    void rejectsAnUnboundDeploymentOrUnqualifiedCredentialBeforePublication() {
        var fence = new EmbeddingModelDescriptor.DeploymentFence("one", "ab".repeat(32));
        assertThatThrownBy(() -> MetaEmbeddingRegistry.encode("tenant", model("literal", fence), ID))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("scheme");
        var unbound = model("", EmbeddingModelDescriptor.DeploymentFence.unbound());
        assertThatThrownBy(() -> MetaEmbeddingRegistry.encode("tenant", unbound, ID))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("deployment fence");
    }
}

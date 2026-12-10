package org.pangrova.ai.worker.context;

import org.pangrova.ai.api.enums.AiOperation;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BoundAiInvocationTest {

    @Test
    void requiresFixedDimensionForEmbeddingOutput() {
        assertThatThrownBy(() -> binding(
                AiOperation.EMBEDDING, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("outputVectorDimension");
        assertThatThrownBy(() -> binding(
                AiOperation.EMBEDDING, 65_536))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("outputVectorDimension");
    }

    @Test
    void rejectsVectorDimensionForNonEmbeddingOperation() {
        assertThatThrownBy(() -> binding(
                AiOperation.TEXT_GENERATION, 384))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not declare a vector dimension");
    }

    @Test
    void rejectsDeploymentBindingThatRepeatsThePublicModelSignature() {
        assertThatThrownBy(() -> new BoundAiInvocation(
                "ai-test", "model-a", "v1", new byte[32], new byte[32],
                AiOperation.TEXT_GENERATION,
                "query:stage:task:ai-test",
                new org.pangrova.ai.api.capability.AiRequestConstraints(1000, 500, 262144, 1048576),
                2, 100, 400, 1048576, 4194304, 0, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("instead of repeating the public model signature");
    }

    @Test
    void treatsIndependentlyAllocatedDigestBytesAsTheSameProviderIdentity() {
        var bound = binding(AiOperation.EMBEDDING, 384);
        var reopened = binding(AiOperation.EMBEDDING, 384);

        assertThat(bound).isEqualTo(reopened);
        assertThat(bound.hashCode()).isEqualTo(reopened.hashCode());
        bound.requireExactProvider(reopened.modelId(), reopened.modelVersion(),
                reopened.modelSignatureSha256(), reopened.operation());
    }

    private static BoundAiInvocation binding(
            AiOperation operation, int dimension) {
        return new BoundAiInvocation(
                "ai-test", "model-a", "v1", new byte[32],
                "b".repeat(32).getBytes(java.nio.charset.StandardCharsets.UTF_8), operation,
                "query:stage:task:ai-test", new org.pangrova.ai.api.capability.AiRequestConstraints(1000, 500, 262144, 1048576),
                2, 100, 400, 1048576, 4194304, 0,
                dimension);
    }
}

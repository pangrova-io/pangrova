package org.pangrova.execution.stage.intent;

import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.protocol.v2.NamedValue;

import java.util.List;

import static org.pangrova.common.validation.Preconditions.requireText;

/**
 * Query-scoped intent to consume one immutable artifact generation.
 * Physical objects are deliberately absent: they are resolved only after
 * task partitioning and only for that task's source object identities.
 */
public record RetrievalGenerationIntent(
        String tenantId,
        String planSourceKey,
        String artifactId,
        String artifactType,
        String generation,
        String sourceId,
        String sourceSnapshot,
        NativeSourceIdentity sourceProof,
        CapabilityRef capability,
        List<NamedValue> invocationOptions,
        int candidateLimit,
        java.util.Optional<String> generatedVectorColumn) {

    public RetrievalGenerationIntent(String tenantId, String planSourceKey, String artifactId, String artifactType,
            String generation, String sourceId, String sourceSnapshot, NativeSourceIdentity sourceProof,
            CapabilityRef capability, List<NamedValue> invocationOptions, int candidateLimit) {
        this(tenantId, planSourceKey, artifactId, artifactType, generation, sourceId, sourceSnapshot,
                sourceProof, capability, invocationOptions, candidateLimit, java.util.Optional.empty());
    }

    public RetrievalGenerationIntent {
        requireText(tenantId, "tenantId");
        requireText(planSourceKey, "planSourceKey");
        requireText(artifactId, "artifactId");
        requireText(artifactType, "artifactType");
        requireText(generation, "generation");
        requireText(sourceId, "sourceId");
        requireText(sourceSnapshot, "sourceSnapshot");
        java.util.Objects.requireNonNull(sourceProof, "sourceProof");
        if (capability == null || capability.getCapabilityId().isBlank()
                || capability.getSemanticVersion().isBlank()
                || capability.getSignatureSha256().size() != 32) {
            throw new IllegalArgumentException("capability identity is incomplete");
        }
        // Keep a canonical value owned by this intent; the wire message is immutable.
        capability = capability.toBuilder().build();
        if (candidateLimit <= 0
                || candidateLimit
                        > org.pangrova.protocol.retrieval.RetrievalMergeSpec
                                .MAX_CANDIDATE_ROWS) {
            throw new IllegalArgumentException("candidateLimit is outside the bounded range");
        }
        java.util.Objects.requireNonNull(generatedVectorColumn).ifPresent(column -> {
            requireText(column, "generated ANN target column");
            if (!"VECTOR_INDEX".equals(artifactType) || !planSourceKey.equals("VECTOR:" + column)) {
                throw new IllegalArgumentException("Generated ANN intent differs from its exact target");
            }
        });
        invocationOptions = List.copyOf(invocationOptions);
        java.util.HashSet<String> names = new java.util.HashSet<>();
        if (invocationOptions.stream().anyMatch(option -> option.getName().isBlank()
                || !option.hasValue() || !names.add(option.getName()))) {
            throw new IllegalArgumentException(
                    "invocation options are blank, duplicated or untyped");
        }
    }
}

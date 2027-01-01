package org.pangrova.ai.control.model;

import org.pangrova.ai.api.model.AiModelCatalogDescriptor;
import org.pangrova.ai.control.exception.VersionConflictException;

import java.util.Objects;

/** Builds and validates one fully deployment-bound AI model catalog revision. */
public final class AiModelRevision {

    private AiModelRevision() {}

    /** Applies a serving update while preserving immutable model identity and contract. */
    public static AiModelCatalogDescriptor applyUpdate(
            AiModelCatalogDescriptor current, AiModelUpdateRequest update) {
        Objects.requireNonNull(current, "current must not be null");
        Objects.requireNonNull(update, "update must not be null");
        if (!update.hasUpdates()) {
            throw new IllegalArgumentException("No fields to update in ALTER request");
        }
        return new AiModelCatalogDescriptor(
                current.name(),
                current.kind(),
                new AiModelCatalogDescriptor.ProviderRoute(
                        current.provider(),
                        update.endpoint().orElse(current.endpoint()),
                        update.apiKeySecret().orElse(current.apiKeySecret())),
                current.contract(),
                new AiModelCatalogDescriptor.ServingLimits(
                        update.maxBatchSize().orElse(current.maxBatchSize()),
                        update.maxRequestsPerSecond().orElse(current.maxRequestsPerSecond())),
                Math.addExact(current.version(), 1),
                AiModelCatalogDescriptor.DeploymentFence.unbound());
    }

    /** Rejects an ALTER replacement that would break model identity or deployment fencing. */
    public static void requireValidReplacement(
            String name,
            AiModelCatalogDescriptor current,
            AiModelCatalogDescriptor replacement,
            int expectedVersion) {
        Objects.requireNonNull(replacement, "replacement must not be null");
        if (current.version() != expectedVersion) {
            throw new VersionConflictException(name, expectedVersion, current.version());
        }
        if (!name.equals(replacement.name())
                || replacement.version() != Math.addExact(expectedVersion, 1)) {
            throw new IllegalArgumentException(
                    "Replacement name/version does not match ALTER target");
        }
        if (current.kind() != replacement.kind()
                || !current.provider().equals(replacement.provider())
                || !current.contract().equals(replacement.contract())) {
            throw new IllegalArgumentException(
                    "ALTER cannot change model kind, provider or generation contract");
        }
        if (!replacement.isDeploymentBound()) {
            throw new IllegalArgumentException(
                    "ALTER replacement must be bound to an exact Worker deployment");
        }
    }
}

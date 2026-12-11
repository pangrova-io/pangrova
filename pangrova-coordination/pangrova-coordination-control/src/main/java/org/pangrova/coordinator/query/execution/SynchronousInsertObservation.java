package org.pangrova.coordinator.query.execution;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.planner.analysis.GeneratedSynchronousInsertProof;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.DefinitionSnapshot;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.util.Objects;

/** Joins the protected write input with the existing write owner's exact model observation. */
@Internal
public record SynchronousInsertObservation(GeneratedSynchronousInsertProof proof, DefinitionSnapshot definition) {
    public SynchronousInsertObservation {
        Objects.requireNonNull(proof, "proof");
        Objects.requireNonNull(definition, "definition");
        var names = definition.models().stream().map(model -> model.logicalName())
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        if (!definition.declaration().equals(proof.declaration())
                || proof.targets().stream().anyMatch(target -> !names.contains(target.logicalModelName()))) {
            throw new IllegalArgumentException(
                    "Synchronous INSERT observation differs from the original write receipt");
        }
    }

    /** No authority is added: the original allocation receipt already captured the exact model deployments. */
    public static SynchronousInsertObservation fromReceipt(GeneratedSynchronousInsertProof proof,
            WriteAuthorizationReceipt receipt) {
        var definition = DeferredAuthorizationScopeCodec.decode(receipt.authorizationScope()).definitionSnapshot()
                .orElseThrow(() -> new IllegalArgumentException(
                        "Generated INSERT lacks its original write definition"));
        if (!receipt.declaration().equals(definition.declaration())) {
            throw new IllegalArgumentException("Original write receipt declaration differs from its exact scope");
        }
        return new SynchronousInsertObservation(proof, definition);
    }
}

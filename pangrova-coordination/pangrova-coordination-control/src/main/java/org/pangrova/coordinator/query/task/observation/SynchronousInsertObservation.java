package org.pangrova.coordinator.query.task.observation;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.planner.analysis.GeneratedSynchronousInsertProof;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.DefinitionSnapshot;
import org.pangrova.security.api.authorization.SynchronousGeneratedWrite;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.capability.CapabilityIdentities;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.CoveragePolicy;
import org.pangrova.protocol.v2.FallbackPolicy;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.RetryClass;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import org.pangrova.scheduler.placement.WorkerCapabilityMatcher;

import java.util.List;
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

    /** The same current model observation must survive both stage binding and actual issued Native request. */
    public static void requireModel(SynchronousGeneratedWrite.Target target, DefinitionSnapshot definition,
            OperatorBinding binding) {
        var original = definition.models().stream().filter(value ->
                value.logicalName().equals(target.logicalModelName())).findFirst().orElseThrow();
        var model = binding.getModel();
        var policy = binding.getExecutionPolicy();
        if (!binding.hasModel() || !CapabilityIdentities.matches(binding.getCapability(),
                BuiltInCapabilityCatalog.aiEmbeddingPlanRef())
                || !model.getModel().getId().equals(target.logicalModelName())
                || !model.getModel().getVersion().equals(original.deploymentVersion())
                || !java.util.HexFormat.of().formatHex(model.getModel().getSignatureSha256().toByteArray())
                        .equals(original.signature()) || model.getBindingContractSha256().size() != 32
                || VectorLogicalType.requireDimension(model.getOutputType()) != target.vectorDimension()
                || policy.getCoveragePolicy() != CoveragePolicy.COVERAGE_POLICY_REQUIRE_COMPLETE
                || policy.getFallbackPolicy() != FallbackPolicy.FALLBACK_POLICY_FORBID
                || policy.getRetryClass() != RetryClass.RETRY_CLASS_PROVIDER_IDEMPOTENCY_KEY) {
            throw new IllegalArgumentException("Synchronous INSERT model differs from its exact declared output");
        }
    }

    /** No authority is added: the original allocation receipt already captured the exact model deployments. */
    public static SynchronousInsertObservation fromReceipt(GeneratedSynchronousInsertProof proof, String executionId,
            WriteAuthorizationReceipt receipt) {
        var definition = DeferredAuthorizationScopeCodec.decode(receipt.authorizationScope()).definitionSnapshot()
                .orElseThrow(() -> new IllegalArgumentException(
                        "Generated INSERT lacks its original write definition"));
        var synchronous = DeferredAuthorizationScopeCodec.synchronousWrite(receipt).orElseThrow(() ->
                new IllegalArgumentException("Original write receipt lacks the exact synchronous INSERT plan"));
        if (!synchronous.plan().equals(proof.forExecution(executionId)) || synchronous.completion().isPresent()) {
            throw new IllegalArgumentException("Original write receipt differs from the actual unissued INSERT plan");
        }
        if (!receipt.declaration().equals(definition.declaration())) {
            throw new IllegalArgumentException("Original write receipt declaration differs from its exact scope");
        }
        return new SynchronousInsertObservation(proof, definition);
    }

    /** Both original model resolution and the exact selected Worker must carry the same deployment contract. */
    public static boolean supportsInventory(CapabilityInventory inventory, String expected,
            List<OperatorBinding> bindings) {
        if (!Sha256Digests.matchesSha256(inventory.toByteArray(), expected)
                || !WorkerCapabilityMatcher.supports(inventory, bindings)) {
            return false;
        }
        return bindings.stream().filter(OperatorBinding::hasModel).allMatch(binding ->
                inventory.getModelsList().stream().filter(value -> value.getModel().equals(
                        binding.getModel().getModel())).anyMatch(value ->
                        value.getCapabilityContractsList().stream().anyMatch(contract ->
                                CapabilityIdentities.matches(contract.getCapability(), binding.getCapability())
                                        && contract.getOutputType().equals(binding.getModel().getOutputType())
                                        && contract.getBindingContractSha256().equals(
                                                binding.getModel().getBindingContractSha256()))));
    }
}

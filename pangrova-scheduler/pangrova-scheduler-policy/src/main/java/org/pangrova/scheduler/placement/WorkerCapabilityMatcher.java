package org.pangrova.scheduler.placement;

import org.pangrova.protocol.v2.ArtifactFormatRef;
import org.pangrova.protocol.v2.CapabilityDescriptor;
import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.capability.CapabilityIdentities;

import com.google.protobuf.ByteString;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Exact matcher between a plan/binding requirement and Native Worker inventory. */
public final class WorkerCapabilityMatcher {

    private WorkerCapabilityMatcher() {}

    /**
     * Returns true only when a Worker advertises the same semantic capability
     * version and signature, and (when supplied) the exact immutable artifact
     * format. A plan may omit implementation_build_id to permit a rolling
     * binary upgrade; when present it is matched exactly.
     */
    public static boolean supports(
            CapabilityInventory inventory,
            CapabilityRef required,
            ArtifactFormatRef requiredFormat) {
        Objects.requireNonNull(inventory, "inventory must not be null");
        Objects.requireNonNull(required, "required capability must not be null");
        requirePlanIdentity(required);
        if (requiredFormat != null) {
            requireFormatIdentity(requiredFormat);
        }
        return inventory.getCapabilitiesList().stream()
                .filter(descriptor -> org.pangrova.protocol.capability.CapabilityIdentities.matches(
                        descriptor.getRef(), required))
                .anyMatch(descriptor -> requiredFormat == null
                        || supportsFormat(descriptor, requiredFormat));
    }

    /** Returns true only when every typed operator and exact model is available. */
    public static boolean supports(
            CapabilityInventory inventory, List<OperatorBinding> bindings) {
        Objects.requireNonNull(inventory, "inventory must not be null");
        Objects.requireNonNull(bindings, "bindings must not be null");
        if (!generatedCacheFits(inventory, bindings)) return false;
        return bindings.stream().allMatch(binding -> {
            boolean capability = supports(inventory, binding.getCapability(), null)
                    && (!binding.hasOutputArtifact() || supports(inventory,
                            binding.getCapability(), binding.getOutputArtifact().getFormat()))
                    && binding.getArtifactsList().stream().allMatch(artifact ->
                            supports(inventory, binding.getCapability(), artifact.getFormat()));
            return capability && (!binding.hasModel()
                    || supportsModel(inventory, binding));
        });
    }

    /** Task-local materialized overlay objects remain pinned simultaneously; templates are not partition budgets. */
    private static boolean generatedCacheFits(CapabilityInventory inventory, List<OperatorBinding> bindings) {
        Map<CacheObject, Long> retained = new HashMap<>();
        long total = 0;
        try {
            for (var binding : bindings) {
                var capability = binding.getCapability();
                if (!CapabilityIdentities.matches(capability, BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef())
                        && !CapabilityIdentities.matches(
                                capability, BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef())) {
                    continue;
                }
                for (ArtifactBinding artifact : binding.getArtifactsList()) {
                    for (ArtifactObject object : artifact.getSplitObjectsList()) {
                        var authority = artifact.getOriginalGeneratedValuesStorage().toByteString();
                        boolean versioned = artifact.hasOriginalGeneratedValuesStorage()
                                || !object.getS3VersionId().isEmpty();
                        var key = new CacheObject(authority, object.getOpaqueUri(), object.getChecksum().getDigest(),
                                versioned ? object : ArtifactObject.getDefaultInstance());
                        if (object.getSizeBytes() <= 0) return false;
                        Long prior = retained.putIfAbsent(key, object.getSizeBytes());
                        if (prior == null) {
                            total = Math.addExact(total, object.getSizeBytes());
                        } else if (prior != object.getSizeBytes()) {
                            return false;
                        }
                    }
                }
            }
        } catch (ArithmeticException overflow) {
            return false;
        }
        return total == 0 || (inventory.getImmutableArtifactCacheCapacityBytes() > 0
                && total <= inventory.getImmutableArtifactCacheCapacityBytes());
    }

    private record CacheObject(ByteString authority, String uri, ByteString checksum, ArtifactObject versioned) {}

    private static boolean supportsModel(
            CapabilityInventory inventory, OperatorBinding binding) {
        var requiredModel = binding.getModel().getModel();
        if (requiredModel.getId().isBlank()
                || requiredModel.getVersion().isBlank()
                || requiredModel.getSignatureSha256().size() != 32) {
            throw new IllegalArgumentException(
                    "required model identity is incomplete");
        }
        return inventory.getModelsList().stream()
                .filter(availability -> availability.getModel().equals(requiredModel))
                .anyMatch(availability -> availability.getCapabilityContractsList().stream()
                        .anyMatch(contract -> org.pangrova.protocol.capability.CapabilityIdentities.matches(
                                contract.getCapability(), binding.getCapability())
                                && contract.getOutputType().equals(
                                        binding.getModel().getOutputType())));
    }

    private static boolean supportsFormat(
            CapabilityDescriptor descriptor,
            ArtifactFormatRef required) {
        return descriptor.getSupportedArtifactFormatsList().stream()
                .anyMatch(advertised -> advertised.getFormatId().equals(required.getFormatId())
                        && advertised.getMajorVersion() == required.getMajorVersion()
                        && advertised.getMinorVersion() == required.getMinorVersion()
                        && advertised.getSchemaSha256().equals(required.getSchemaSha256())
                        && advertised.getWriterBuildId().equals(required.getWriterBuildId()));
    }

    private static void requirePlanIdentity(CapabilityRef ref) {
        if (ref.getCapabilityId().isBlank()
                || ref.getSemanticVersion().isBlank()
                || ref.getSignatureSha256().size() != 32) {
            throw new IllegalArgumentException("required capability identity is incomplete");
        }
    }

    private static void requireFormatIdentity(ArtifactFormatRef format) {
        if (format.getFormatId().isBlank()
                || format.getMajorVersion() == 0
                || format.getSchemaSha256().size() != 32
                || format.getWriterBuildId().isBlank()) {
            throw new IllegalArgumentException("required artifact format identity is incomplete");
        }
    }
}

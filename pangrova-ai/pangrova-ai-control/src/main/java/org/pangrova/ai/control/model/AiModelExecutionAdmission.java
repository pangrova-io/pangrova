/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.ai.control.model;

import org.pangrova.ai.api.model.AiModelCatalogDescriptor;
import org.pangrova.ai.api.model.AiModelKind;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.capability.CapabilityIdentities;
import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.protocol.v2.ModelAvailability;
import org.pangrova.protocol.v2.ModelCapabilityContract;

import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** Enforces the catalog fence and serving envelope for one exact Worker generation deployment. */
public final class AiModelExecutionAdmission {

    private AiModelExecutionAdmission() {}

    /** Returns the exact capability a registered kind must be invoked through. */
    public static CapabilityRef capability(AiModelKind kind) {
        Objects.requireNonNull(kind, "kind must not be null");
        return switch (kind) {
            case AI_COMPLETE -> BuiltInCapabilityCatalog.aiTextGenerationPlanRef();
            case MULTIMODAL -> BuiltInCapabilityCatalog.aiMultimodalGenerationPlanRef();
            case EMBEDDING -> throw new IllegalArgumentException(
                    "Embedding models use CREATE EMBEDDING MODEL");
        };
    }

    /** Returns whether the capability is one of the native generative model operations. */
    public static boolean isGenerationCapability(CapabilityRef capability) {
        return generationKind(capability) != null;
    }

    /** Returns the registered model kind that owns the capability, or rejects a foreign one. */
    public static AiModelKind kindFor(CapabilityRef capability) {
        AiModelKind kind = generationKind(capability);
        if (kind == null) {
            throw new IllegalArgumentException("Capability is not a native AI model operation");
        }
        return kind;
    }

    private static AiModelKind generationKind(CapabilityRef capability) {
        if (capability == null) {
            return null;
        }
        if (CapabilityIdentities.matches(
                BuiltInCapabilityCatalog.aiTextGenerationPlanRef(), capability)) {
            return AiModelKind.AI_COMPLETE;
        }
        if (CapabilityIdentities.matches(
                BuiltInCapabilityCatalog.aiMultimodalGenerationPlanRef(), capability)) {
            return AiModelKind.MULTIMODAL;
        }
        return null;
    }

    /** Binds a new catalog descriptor to an active exact Worker deployment. */
    public static AiModelCatalogDescriptor bind(
            AiModelCatalogDescriptor descriptor, ModelAvailability availability) {
        requireAdvertisedContract(descriptor, availability, false);
        return new AiModelCatalogDescriptor(
                descriptor.name(), descriptor.kind(), descriptor.route(),
                descriptor.contract(), descriptor.limits(), descriptor.version(),
                new AiModelCatalogDescriptor.DeploymentFence(
                        availability.getModel().getVersion(), signature(availability)));
    }

    /** Requires an active Worker advertisement to match the persisted catalog fence. */
    public static void requireCompatible(
            AiModelCatalogDescriptor descriptor, ModelAvailability availability) {
        requireAdvertisedContract(descriptor, availability, true);
        if (!descriptor.deploymentVersion().equals(availability.getModel().getVersion())
                || !descriptor.deploymentSignatureSha256().equals(signature(availability))) {
            throw validation("Worker deployment identity does not match catalog revision for model '"
                    + descriptor.name() + "'");
        }
    }

    private static void requireAdvertisedContract(
            AiModelCatalogDescriptor descriptor,
            ModelAvailability availability,
            boolean requireBound) {
        Objects.requireNonNull(descriptor, "descriptor must not be null");
        Objects.requireNonNull(availability, "availability must not be null");
        if (requireBound && !descriptor.isDeploymentBound()) {
            throw validation("AI model catalog revision is not bound to an active deployment: "
                    + descriptor.name());
        }
        if (!descriptor.name().equals(availability.getModel().getId())) {
            throw validation("Worker model name does not match catalog model '"
                    + descriptor.name() + "'");
        }
        CapabilityRef required = capability(descriptor.kind());
        generationContract(availability, required, descriptor.name());
        if (availability.getLimits().getMaxBatchItems() != descriptor.maxBatchSize()) {
            throw validation("Worker max batch size does not match catalog contract for model '"
                    + descriptor.name() + "'");
        }
        if (availability.getLimits().getMaxOutputTokens() != descriptor.maxOutputTokens()) {
            throw validation("Worker max output tokens does not match catalog contract for model '"
                    + descriptor.name() + "'");
        }
        if (availability.getLimits().getMaxMediaBytes() != descriptor.maxMediaBytes()) {
            throw validation("Worker max media bytes does not match catalog contract for model '"
                    + descriptor.name() + "'");
        }
    }

    private static ModelCapabilityContract generationContract(
            ModelAvailability availability, CapabilityRef required, String modelName) {
        List<ModelCapabilityContract> matches = availability.getCapabilityContractsList().stream()
                .filter(contract -> CapabilityIdentities.matches(
                        contract.getCapability(), required))
                .toList();
        if (matches.size() != 1) {
            throw validation("Worker must advertise one exact generation output for model '"
                    + modelName + "'");
        }
        return matches.get(0);
    }

    private static String signature(ModelAvailability availability) {
        byte[] signature = availability.getModel().getSignatureSha256().toByteArray();
        if (signature.length != 32) {
            throw validation("Worker model has an invalid deployment signature: "
                    + availability.getModel().getId());
        }
        return HexFormat.of().formatHex(signature);
    }

    private static PangrovaException validation(String message) {
        return new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, message);
    }
}

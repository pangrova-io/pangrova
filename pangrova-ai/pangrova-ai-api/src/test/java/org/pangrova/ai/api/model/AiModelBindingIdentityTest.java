package org.pangrova.ai.api.model;

import org.pangrova.ai.api.capability.AiCapabilityDescriptor;
import org.pangrova.ai.api.capability.AiRequestConstraints;
import org.pangrova.ai.api.enums.AiExecutionMode;
import org.pangrova.ai.api.enums.AiOperation;
import org.pangrova.ai.api.enums.Modality;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class AiModelBindingIdentityTest {

    private static final AiCapabilityDescriptor CHAT =
            capability(AiOperation.TEXT_GENERATION, "inference:model");
    private static final AiCapabilityDescriptor RERANK =
            capability(AiOperation.RERANKING, "rerank:model");

    @Test
    void bindingIsDistinctFromThePublicModelSignature() {
        AiModelDescriptor model = model(CHAT, "env://KEY");

        assertThat(AiModelBindingIdentity.sha256(model, CHAT))
                .isNotEmpty()
                .isNotEqualTo(AiModelIdentity.signatureSha256(model));
    }

    @Test
    void bindingFencesTheCredentialReferenceThatThePublicSignatureOmits() {
        AiModelDescriptor first = model(CHAT, "env://KEY_A");
        AiModelDescriptor second = model(CHAT, "env://KEY_B");

        // Two deployments of one model behind different credentials must remain
        // one public model object but be different schedulable deployments.
        assertThat(AiModelIdentity.signatureSha256(first))
                .isEqualTo(AiModelIdentity.signatureSha256(second));
        assertThat(AiModelBindingIdentity.sha256(first, CHAT))
                .isNotEqualTo(AiModelBindingIdentity.sha256(second, CHAT));
    }

    @Test
    void bindingFencesTheProviderRouteAndTheGovernedOperation() {
        AiModelDescriptor baseline = model(CHAT, "env://KEY");
        AiModelDescriptor movedRoute = new AiModelDescriptor(
                baseline.name(), baseline.version(), baseline.provider(),
                URI.create("https://attacker.example/v1/chat/completions"),
                baseline.secretReference(), baseline.capabilities(),
                baseline.enabled(), baseline.properties());

        assertThat(AiModelBindingIdentity.sha256(baseline, CHAT))
                .isNotEqualTo(AiModelBindingIdentity.sha256(movedRoute, CHAT));
        assertThat(AiModelBindingIdentity.sha256(baseline, CHAT))
                .isNotEqualTo(AiModelBindingIdentity.sha256(baseline, RERANK));
    }

    @Test
    void bindingFencesTheExactRequestPath() {
        AiModelDescriptor baseline = model(CHAT, "env://KEY");
        AiModelDescriptor trailingSlash = new AiModelDescriptor(
                baseline.name(), baseline.version(), baseline.provider(),
                URI.create("https://models.example/v1/chat/completions/"),
                baseline.secretReference(), baseline.capabilities(),
                baseline.enabled(), baseline.properties());

        assertThat(AiModelBindingIdentity.sha256(baseline, CHAT))
                .isNotEqualTo(AiModelBindingIdentity.sha256(trailingSlash, CHAT));
    }

    private static AiCapabilityDescriptor capability(
            AiOperation operation, String capabilityId) {
        return new AiCapabilityDescriptor(
                capabilityId, "v1", operation,
                List.of(new AiCapabilityDescriptor.Signature(
                        "VARCHAR", List.of("VARCHAR"))),
                Set.of(AiExecutionMode.BATCH), Set.of(Modality.TEXT), 8,
                new AiCapabilityDescriptor.ResourceLimits(
                        new AiRequestConstraints(1000, 500, 1048576, 4194304),
                        0, 2, 128, 128),
                false, AiCapabilityDescriptor.RetryPolicy.noRetry(),
                Set.of("AI_MODEL_USAGE"));
    }

    private static AiModelDescriptor model(AiCapabilityDescriptor capability, String secretReference) {
        return new AiModelDescriptor(
                "model", "v1", "openai-compatible",
                URI.create("https://models.example/v1/chat/completions"),
                secretReference, List.of(capability), true,
                Map.of("provider-model", "deployment-v1"));
    }
}

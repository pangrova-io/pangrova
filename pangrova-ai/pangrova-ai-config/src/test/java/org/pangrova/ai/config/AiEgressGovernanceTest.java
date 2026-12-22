package org.pangrova.ai.config;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.api.model.AiModelDescriptor;

import java.net.URI;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import org.pangrova.ai.api.enums.AiOperation;
import org.pangrova.ai.api.enums.Modality;
import org.pangrova.ai.api.provider.AiProviderFactory;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Blob-capable models need explicit tenant consent and an endpoint host allowlist. */
class AiEgressGovernanceTest {

    private static Map<String, String> visionModel(String endpoint, String egressHosts) {
        var properties = new LinkedHashMap<String, String>();
        properties.put("models.vision.name", "vision");
        properties.put("models.vision.version", "2026-01-01");
        properties.put("models.vision.provider", "openai-responses");
        properties.put("models.vision.provider-model", "gpt-4o");
        properties.put("models.vision.endpoint", endpoint);
        properties.put("models.vision.capabilities", "inference,multimodal");
        properties.put("models.vision.modalities", "TEXT,IMAGE");
        properties.put("models.vision.authentication", "none");
        properties.put("models.vision.max-batch-size", "1");
        properties.put("models.vision.max-input-tokens", "8192");
        properties.put("models.vision.max-output-tokens", "1024");
        properties.put("models.vision.max-media-bytes", "1048576");
        properties.put("models.vision.max-concurrency", "1");
        properties.put("models.vision.max-provider-items-per-task", "16");
        properties.put("models.vision.max-provider-attempts-per-task", "32");
        properties.put("models.vision.max-request-bytes", "262144");
        properties.put("models.vision.max-response-bytes", "1048576");
        if (egressHosts != null) {
            properties.put("models.vision.authorization.egress-hosts", egressHosts);
        }
        return properties;
    }

    private static AiModelDescriptor parse(Map<String, String> properties) {
        return AiModelConfigParser.parse(properties, true).get("vision");
    }

    // The external factory is a configuration-only contract fixture, not a
    // deployed embedding provider or evidence of model quality.
    private static final AiProviderFactories EXTERNAL_FACTORIES =
            new AiProviderFactories(List.of(new AiProviderFactory() {
                @Override public int apiVersion() { return API_VERSION; }
                @Override public Set<String> dialects() { return Set.of("external-fixture"); }
                @Override public boolean embeddingDeterministic() { return false; }
                @Override public void validate(String dialect, URI endpoint, Set<AiOperation> capabilities,
                        Set<Modality> modalities, int maxBatchSize, String modelName) {
                    assertThat(capabilities).containsExactly(AiOperation.EMBEDDING);
                    assertThat(modalities).containsExactlyInAnyOrder(Modality.TEXT, Modality.IMAGE);
                }
            }));

    private static Map<String, String> externalModel() {
        var properties = visionModel("https://provider.example/v1/embedding", "provider.example");
        properties.put("models.vision.provider", "external-fixture");
        properties.put("models.vision.provider-model", "external-model");
        properties.put("models.vision.capabilities", "embedding");
        properties.put("models.vision.embedding-dimension", "128");
        return properties;
    }

    private static AiModelDescriptor parseExternal(Map<String, String> properties, boolean loaderAvailable) {
        return AiModelConfigParser.parse(properties, loaderAvailable, EXTERNAL_FACTORIES).get("vision");
    }

    @Test
    void externalEmbeddingAdvertisesFileOnlyWithGovernedLoader() {
        var properties = externalModel();
        var capability = parseExternal(properties, true).capabilities().get(0);
        assertThat(capability.signatures()).extracting(signature -> signature.argumentTypes())
                .containsExactlyInAnyOrder(List.of("VARCHAR"), List.of("FILE"));
        assertThat(capability.requiredPermissions()).contains("AI_MEDIA_EGRESS");
        assertThat(capability.deterministic()).isFalse();
        assertThatThrownBy(() -> parseExternal(properties, false))
                .hasMessageContaining("governed FILE content loader");
    }

    @Test
    void externalEmbeddingRejectsMissingMediaConsentAndBounds() {
        var properties = externalModel();
        properties.remove("models.vision.authorization.egress-hosts");
        assertThatThrownBy(() -> parseExternal(properties, true)).hasMessageContaining("authorization.egress-hosts");
        properties.put("models.vision.authorization.egress-hosts", "provider.example");
        properties.remove("models.vision.max-media-bytes");
        assertThatThrownBy(() -> parseExternal(properties, true)).hasMessageContaining("max-media-bytes");
    }

    @Test
    void generatedReuseRequiresConsentAndAnImmutableDeterministicProvider() {
        var properties = externalModel();
        properties.put("models.vision.provider-revision-sha256", "a".repeat(64));
        properties.put("models.vision.generated-embedding-reuse", "true");
        assertThatThrownBy(() -> parseExternal(properties, true)).hasMessageContaining("deterministic embedding");
        properties.put("models.vision.provider", "openai-compatible");
        properties.put("models.vision.endpoint", "https://provider.example/v1/embeddings");
        properties.put("models.vision.modalities", "TEXT");
        properties.remove("models.vision.provider-revision-sha256");
        assertThatThrownBy(() -> parse(properties)).hasMessageContaining("provider-revision-sha256");
        properties.put("models.vision.provider-revision-sha256", "b".repeat(64));
        var enabled = parse(properties);
        properties.put("models.vision.generated-embedding-reuse", "yes");
        assertThatThrownBy(() -> parse(properties)).hasMessageContaining("true or false");
        properties.put("models.vision.generated-embedding-reuse", "false");
        var disabled = parse(properties);
        properties.remove("models.vision.generated-embedding-reuse");
        assertThat(disabled).isEqualTo(parse(properties));
        assertThat(org.pangrova.ai.api.model.AiModelIdentity.signatureSha256(enabled))
                .isNotEqualTo(org.pangrova.ai.api.model.AiModelIdentity.signatureSha256(disabled));
    }

    @Test
    void externalRevisionIsCanonicalAndBindsDeploymentIdentity() {
        var properties = externalModel();
        properties.put("models.vision.provider-revision-sha256", "not-a-revision");
        assertThatThrownBy(() -> parseExternal(properties, true)).hasMessageContaining("lowercase SHA-256");
        properties.put("models.vision.provider-revision-sha256", "a".repeat(64));
        AiModelDescriptor first = parseExternal(properties, true);
        properties.put("models.vision.provider-revision-sha256", "b".repeat(64));
        AiModelDescriptor second = parseExternal(properties, true);
        assertThat(org.pangrova.ai.api.model.AiModelIdentity.signatureSha256(first))
                .isNotEqualTo(org.pangrova.ai.api.model.AiModelIdentity.signatureSha256(second));
    }

    @Test
    void blobCapableModelWithoutEgressHostsFailsClosed() {
        assertThatThrownBy(() -> parse(visionModel("https://api.example.com/v1/responses", null)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("authorization.egress-hosts");
    }

    @Test
    void blobCapableModelRejectsAnUnlistedHost() {
        assertThatThrownBy(() -> parse(visionModel(
                "https://api.example.com/v1/responses", "other.example.com")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("api.example.com");
    }

    @Test
    void exactHostGrantsMediaEgressPermission() {
        AiModelDescriptor model = parse(visionModel(
                "https://api.example.com/v1/responses", "api.example.com"));

        assertThat(model.capabilities())
                .allSatisfy(capability -> assertThat(capability.requiredPermissions())
                        .contains("AI_MODEL_USAGE"));
        assertThat(model.capabilities())
                .anySatisfy(capability -> assertThat(capability.requiredPermissions())
                        .contains("AI_MEDIA_EGRESS"));
    }

    @Test
    void wildcardHostAllowsSubdomains() {
        AiModelDescriptor model = parse(visionModel(
                "https://vision.example.com/v1/responses", "*.example.com"));

        assertThat(model.capabilities()).isNotEmpty();
    }

    @Test
    void loopbackMediaEndpointNeedsNoEgressHosts() {
        AiModelDescriptor model = parse(visionModel(
                "https://localhost/v1/responses", null));

        assertThat(model.capabilities()).isNotEmpty();
    }

    @Test
    void textOnlyModelKeepsOnlyTheUsagePermission() {
        var properties = new LinkedHashMap<>(visionModel(
                "https://api.example.com/v1/responses", "api.example.com"));
        properties.put("models.vision.capabilities", "inference");
        properties.remove("models.vision.modalities");
        properties.put("models.vision.max-media-bytes", "0");

        AiModelDescriptor model = parse(properties);

        assertThat(model.capabilities())
                .allSatisfy(capability -> assertThat(capability.requiredPermissions())
                        .containsExactly("AI_MODEL_USAGE"));
    }
}

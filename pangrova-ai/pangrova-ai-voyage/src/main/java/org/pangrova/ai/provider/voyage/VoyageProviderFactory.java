package org.pangrova.ai.provider.voyage;

import java.net.URI;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import org.pangrova.ai.api.embedding.BlobReference;
import org.pangrova.ai.api.embedding.EmbeddingProvider;
import org.pangrova.ai.api.enums.AiOperation;
import org.pangrova.ai.api.enums.Modality;
import org.pangrova.ai.api.model.AiModelDescriptor;
import org.pangrova.ai.api.provider.AiProviderFactory;
import org.pangrova.ai.http.embedding.SharedSpaceEmbeddingProvider;

/** Optional Voyage multimodal-3 HTTP dialect. The service model name is not a weight attestation. */
public final class VoyageProviderFactory implements AiProviderFactory {
    static final String MODEL = "voyage-multimodal-3";
    static final int DIMENSION = 1024;
    static final long MAX_IMAGE_BYTES = 20_000_000;
    static final long MAX_REQUEST_BYTES = 32_000_000;
    static final long MAX_RESPONSE_BYTES = 16_000_000;
    static final int MAX_BATCH = 64;
    static final Set<Modality> MODALITIES = Set.of(Modality.TEXT, Modality.IMAGE);

    static final SharedSpaceEmbeddingProvider.WireModel WIRE =
            new SharedSpaceEmbeddingProvider.WireModel(MODEL, DIMENSION, MAX_IMAGE_BYTES, MODALITIES, null);

    @Override public boolean embeddingDeterministic() { return false; }
    @Override public int apiVersion() { return API_VERSION; }
    @Override public Set<String> dialects() { return Set.of("voyage-multimodal"); }

    @Override
    public void validate(String dialect, URI endpoint, Set<AiOperation> capabilities,
            Set<Modality> modalities, int maxBatchSize, String modelName) {
        if (!dialects().contains(dialect) || !capabilities.equals(Set.of(AiOperation.EMBEDDING))
                || !modalities.equals(MODALITIES) || maxBatchSize <= 0 || maxBatchSize > MAX_BATCH
                || !"/v1/multimodalembeddings".equals(endpoint.getRawPath())) {
            throw new IllegalArgumentException("Voyage multimodal requires TEXT,IMAGE embedding at "
                    + "/v1/multimodalembeddings and bounded batch size");
        }
    }

    @Override
    public void validateModel(AiModelDescriptor model) {
        var capability = model.requireCapability(AiOperation.EMBEDDING, model.version());
        validate(model.provider(), model.endpoint(), Set.of(AiOperation.EMBEDDING),
                capability.modalities(), capability.maxBatchSize(), model.name());
        var p = model.properties();
        if (!MODEL.equals(p.get("provider-model")) || !"1024".equals(p.get("embedding-dimension"))
                || "unversioned".equalsIgnoreCase(model.version())
                || !p.getOrDefault("query-prefix", "").isEmpty() || !p.getOrDefault("document-prefix", "").isEmpty()
                || capability.deterministic()) {
            throw new IllegalArgumentException("Voyage requires multimodal-3, dimension 1024, "
                    + "explicit deployment version and native semantic purpose");
        }
        var limits = capability.resourceLimits();
        if (limits.requestConstraints().maxInputTokens() > 320_000
                || limits.maxMediaBytes() <= 0 || limits.maxMediaBytes() > MAX_IMAGE_BYTES
                || limits.requestConstraints().maxRequestBytes() > MAX_REQUEST_BYTES
                || limits.requestConstraints().maxResponseBytes() > MAX_RESPONSE_BYTES) {
            throw new IllegalArgumentException("Voyage configured limits exceed bounded media/HTTP cohort");
        }
    }

    @Override
    public EmbeddingProvider createEmbedding(AiModelDescriptor model, String credential,
            Optional<Function<BlobReference, byte[]>> blobLoader) {
        validateModel(model);
        return new SharedSpaceEmbeddingProvider(model, credential, blobLoader.orElseThrow(() ->
                new IllegalArgumentException("Voyage requires governed FILE access")), WIRE);
    }
}

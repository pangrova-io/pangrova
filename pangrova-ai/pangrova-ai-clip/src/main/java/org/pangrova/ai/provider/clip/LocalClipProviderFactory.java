package org.pangrova.ai.provider.clip;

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

/** Pinned local CLIP dual-encoder endpoint; signed V163 retrieval qualification remains separate. */
public final class LocalClipProviderFactory implements AiProviderFactory {
    private static final String MODEL = "openai/clip-vit-base-patch32";
    private static final Set<Modality> MODALITIES = Set.of(Modality.TEXT, Modality.IMAGE);
    private static final int DIMENSION = 512;

    @Override public int apiVersion() { return API_VERSION; }
    @Override public Set<String> dialects() { return Set.of("local-clip"); }

    @Override
    public void validate(String dialect, URI endpoint, Set<AiOperation> operations,
            Set<Modality> modalities, int maxBatchSize, String modelName) {
        if (!dialects().contains(dialect) || !operations.equals(Set.of(AiOperation.EMBEDDING))
                || !modalities.equals(MODALITIES) || maxBatchSize < 1 || maxBatchSize > 16
                || !"/v1/clip-embeddings".equals(endpoint.getRawPath())
                || !Set.of("127.0.0.1", "localhost", "::1", "[::1]").contains(endpoint.getHost())) {
            throw new IllegalArgumentException("Local CLIP requires loopback TEXT,IMAGE embedding "
                    + "at /v1/clip-embeddings, batch size <=16");
        }
    }

    @Override
    public void validateModel(AiModelDescriptor model) {
        var capability = model.requireCapability(AiOperation.EMBEDDING, model.version());
        validate(model.provider(), model.endpoint(), Set.of(AiOperation.EMBEDDING),
                capability.modalities(), capability.maxBatchSize(), model.name());
        var properties = model.properties();
        String revision = properties.get("provider-revision-sha256");
        var limits = capability.resourceLimits();
        if (!MODEL.equals(properties.get("provider-model")) || !"512".equals(properties.get("embedding-dimension"))
                || revision == null || !revision.matches("[0-9a-f]{64}")
                || "unversioned".equalsIgnoreCase(model.version())
                || !"none".equals(properties.get("authentication"))
                || !properties.getOrDefault("query-prefix", "").isEmpty()
                || !properties.getOrDefault("document-prefix", "").isEmpty()
                || limits.maxMediaBytes() <= 0 || limits.maxMediaBytes() > 8_000_000
                || limits.requestConstraints().maxRequestBytes() > 12_000_000
                || limits.requestConstraints().maxResponseBytes() > 1_000_000) {
            throw new IllegalArgumentException("Local CLIP requires exact revision SHA-256, 512 dimensions, "
                    + "bounded input/response and anonymous loopback with no prefixes");
        }
    }

    @Override
    public EmbeddingProvider createEmbedding(AiModelDescriptor model, String credential,
            Optional<Function<BlobReference, byte[]>> blobLoader) {
        validateModel(model);
        return new SharedSpaceEmbeddingProvider(model, credential,
                blobLoader.orElseThrow(() -> new IllegalArgumentException("Local CLIP requires governed FILE access")),
                new SharedSpaceEmbeddingProvider.WireModel(MODEL, DIMENSION, 8_000_000, MODALITIES,
                        model.properties().get("provider-revision-sha256")));
    }
}

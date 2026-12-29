package org.pangrova.metastore.client;

import org.pangrova.testing.integration.e2e.ai.SharedAiProvider;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.util.LinkedHashMap;

/** Owns the provisioned Ollama deployment for the lifetime of the Worker process. */
public final class LiveEmbeddingQualification extends ContainerTestBase {
    private LiveEmbeddingQualification() {}

    public static void main(String[] args) throws Exception {
        try (var provider = new SharedAiProvider()) {
            var options = new LinkedHashMap<String, String>();
            provider.prepare().configForPlugin("ai-inference").forEach((key, value) ->
                    options.put("worker.ai." + key,
                            value.replace(SharedAiProvider.EMBEDDING_LOGICAL_MODEL, "local_all_minilm")));
            System.setProperty("pangrova.test.embedding.endpoint", provider.endpoint("/v1/embeddings"));
            LiveQueryHostQualification.run(args, options);
        }
    }
}

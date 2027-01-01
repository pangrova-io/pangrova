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
            boolean generated = args.length == 2
                    && (args[1].equals("--generated-create") || args[1].equals("--generated-append"));
            if (generated) {
                long calls = provider.requestCount("/v1/embeddings");
                LiveQueryHostQualification.run(args, options);
                org.junit.jupiter.api.Assertions.assertEquals(calls, provider.requestCount("/v1/embeddings"));
                System.out.println("PASS generated declaration triggered no provider operation");
                return;
            }
            var expected = provider.directEmbedding("Pangrova red apple");
            org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.expectedEmbedding(expected);
            long before = provider.requestCount("/v1/embeddings");
            LiveQueryHostQualification.run(args, options);
            org.junit.jupiter.api.Assertions.assertEquals(before + 1, provider.requestCount("/v1/embeddings"));
            System.out.println("PASS real provider called once across authenticated replay and restart");
        }
    }
}

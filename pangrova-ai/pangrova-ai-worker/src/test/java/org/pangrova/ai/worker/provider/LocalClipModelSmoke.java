package org.pangrova.ai.worker.provider;

import java.awt.Color;
import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import javax.imageio.ImageIO;
import org.pangrova.ai.api.embedding.BlobReference;
import org.pangrova.ai.api.embedding.EmbeddingBatchRequest;
import org.pangrova.ai.api.enums.EmbeddingPurpose;
import org.pangrova.ai.api.invocation.AiProviderCallContext;
import org.pangrova.ai.api.invocation.ClientExchange;
import org.pangrova.ai.api.invocation.ExchangeRegistration;
import org.pangrova.ai.api.invocation.PhysicalAttempt;
import org.pangrova.common.crypto.Sha256Digests;

/** Opt-in actual local CLIP smoke, not auto-run by Surefire. Uses real Worker SPI and HTTP transport. */
public final class LocalClipModelSmoke {
    private LocalClipModelSmoke() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !args[1].matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Expected loopback port and trusted checkpoint SHA-256");
        }
        int port = Integer.parseInt(args[0]);
        String revision = args[1];
        Map<String, String> config = new HashMap<>();
        Map.ofEntries(Map.entry("provider", "local-clip"),
                Map.entry("provider-model", "openai/clip-vit-base-patch32"),
                Map.entry("provider-revision-sha256", revision), Map.entry("version", "clip-cpu-smoke-v1"),
                Map.entry("endpoint", "http://127.0.0.1:" + port + "/v1/clip-embeddings"),
                Map.entry("authentication", "none"), Map.entry("capabilities", "embedding"),
                Map.entry("modalities", "TEXT,IMAGE"), Map.entry("max-batch-size", "2"),
                Map.entry("embedding-dimension", "512"), Map.entry("max-input-tokens", "1024"),
                Map.entry("max-concurrency", "1"), Map.entry("max-media-bytes", "100000"),
                Map.entry("max-request-bytes", "100000"), Map.entry("max-response-bytes", "100000"),
                Map.entry("max-provider-items-per-task", "16"), Map.entry("max-provider-attempts-per-task", "8"))
                .forEach((key, value) -> config.put("models.clip." + key, value));

        byte[] square = image(true);
        byte[] circle = image(false);
        BlobReference squareRef = ref(square);
        BlobReference circleRef = ref(circle);
        Map<BlobReference, byte[]> files = Map.of(squareRef, square, circleRef, circle);
        AtomicInteger attempts = new AtomicInteger();
        AtomicInteger loadedFiles = new AtomicInteger();
        try (var registry = new ConfiguredAiProviderRegistry(config, ignored -> {
            throw new AssertionError("Anonymous loopback must not resolve secrets");
        }, reference -> {
            loadedFiles.incrementAndGet();
            byte[] found = files.get(reference);
            require(found != null, "Unknown governed FILE fixture");
            return found.clone();
        })) {
            var model = registry.models().iterator().next();
            var catalog = new org.pangrova.ai.api.embedding.EmbeddingModelDescriptor("clip",
                    new org.pangrova.ai.api.embedding.EmbeddingModelDescriptor.ProviderRoute(
                            "local-clip", "http://127.0.0.1:" + port + "/v1/clip-embeddings", ""),
                    new org.pangrova.ai.api.embedding.EmbeddingModelDescriptor.EmbeddingContract(512, "", ""),
                    new org.pangrova.ai.api.embedding.EmbeddingModelDescriptor.ServingLimits(2, 10),
                    0, org.pangrova.ai.api.embedding.EmbeddingModelDescriptor.DeploymentFence.unbound());
            byte[] workerBinding = org.pangrova.ai.api.embedding.EmbeddingModelBindingIdentity.sha256(model);
            byte[] catalogBinding = org.pangrova.ai.api.embedding.EmbeddingModelBindingIdentity.sha256(catalog);
            require(java.util.Arrays.equals(workerBinding, catalogBinding), "Catalog/Worker binding mismatch");
            System.out.println("Catalog and Worker binding sha256=" + java.util.HexFormat.of().formatHex(workerBinding));
            var provider = registry.resolveEmbedding("clip");
            List<float[]> text = invoke(attempts, () -> provider.embed(EmbeddingBatchRequest.text(
                    EmbeddingPurpose.QUERY, List.of("a red square on white background",
                            "a blue circle on white background"))).vectors());
            List<float[]> images = invoke(attempts, () -> provider.embed(EmbeddingBatchRequest.blob(
                    EmbeddingPurpose.DOCUMENT, List.of(squareRef, circleRef))).vectors());
            require(provider.dimensions() == 512 && provider.modelSignatureSha256().length == 32,
                    "Exact Worker model identity must be bound");
            require(loadedFiles.get() == 2 && attempts.get() == 2, "Expected one actual send per batch and two FILE loads");
            double redMatch = cosine(text.get(0), images.get(0));
            double redMismatch = cosine(text.get(0), images.get(1));
            double blueMatch = cosine(text.get(1), images.get(1));
            double blueMismatch = cosine(text.get(1), images.get(0));
            require(redMatch > redMismatch && blueMatch > blueMismatch, "Actual cross-modal cosine ranking failed");
            double redL2 = l2(text.get(0), images.get(0));
            double redL2Mismatch = l2(text.get(0), images.get(1));
            double blueL2 = l2(text.get(1), images.get(1));
            double blueL2Mismatch = l2(text.get(1), images.get(0));
            require(redL2 < redL2Mismatch && blueL2 < blueL2Mismatch, "Actual cross-modal L2 ranking failed");
            double[] norms = java.util.stream.Stream.concat(text.stream(), images.stream())
                    .mapToDouble(vector -> Math.sqrt(cosine(vector, vector))).toArray();
            for (double norm : norms) {
                require(Math.abs(norm - 1.0) < 0.001, "Non-unit CLIP projection");
            }
            System.out.printf("L2 distances red match=%.8f mismatched=%.8f blue match=%.8f mismatched=%.8f norms=%s%n",
                    redL2, redL2Mismatch, blueL2, blueL2Mismatch, java.util.Arrays.toString(norms));
            System.out.println("Worker model signature sha256=" + java.util.HexFormat.of().formatHex(provider.modelSignatureSha256()));
            System.out.printf("Actual Java registry -> governed HTTP -> CPU CLIP, dimension=512, "
                    + "red match=%.8f mismatched=%.8f blue match=%.8f mismatched=%.8f attempts=%d FILEs=%d%n",
                    redMatch, redMismatch, blueMatch, blueMismatch, attempts.get(), loadedFiles.get());
        }
    }

    private static <T> T invoke(AtomicInteger attempts, java.util.function.Supplier<T> callback) {
        return AiProviderCallContext.callWith("local-clip-smoke", Instant.now().plusSeconds(60), bytes -> {
            attempts.incrementAndGet();
            require(bytes <= 100000, "Request admission bound exceeded");
            return new PhysicalAttempt() {
                private long responseBytes;
                @Override public void acceptResponseBytes(long bytes) {
                    responseBytes += bytes;
                    require(responseBytes <= 100000, "Response admission bound exceeded");
                }
                @Override public ExchangeRegistration registerExchange(ClientExchange exchange) { return () -> {}; }
                @Override public void close() {}
            };
        }, callback);
    }

    private static byte[] image(boolean square) throws Exception {
        BufferedImage image = new BufferedImage(224, 224, BufferedImage.TYPE_INT_RGB);
        var graphics = image.createGraphics();
        try {
            graphics.setColor(Color.WHITE);
            graphics.fillRect(0, 0, 224, 224);
            graphics.setColor(square ? Color.RED : Color.BLUE);
            if (square) {
                graphics.fillRect(32, 32, 161, 161);
            } else {
                graphics.fillOval(32, 32, 161, 161);
            }
        } finally {
            graphics.dispose();
        }
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ImageIO.write(image, "png", output);
        return output.toByteArray();
    }

    private static BlobReference ref(byte[] payload) {
        String sha = Sha256Digests.sha256Hex(payload);
        return new BlobReference("pangrova-blob://v2/" + "a".repeat(64) + "/" + "b".repeat(64) + "/" + sha,
                "image/png", payload.length, sha);
    }

    private static double cosine(float[] left, float[] right) {
        require(left.length == 512 && right.length == 512, "Invalid output dimension");
        double dot = 0;
        for (int i = 0; i < left.length; i++) {
            require(Float.isFinite(left[i]) && Float.isFinite(right[i]), "Non-finite output");
            dot += (double) left[i] * right[i];
        }
        return dot;
    }

    private static double l2(float[] left, float[] right) {
        require(left.length == right.length, "L2 vector dimension mismatch");
        double sum = 0;
        for (int i = 0; i < left.length; i++) {
            double delta = (double) left[i] - right[i];
            sum += delta * delta;
        }
        return Math.sqrt(sum);
    }

    private static void require(boolean condition, String reason) {
        if (!condition) {
            throw new IllegalStateException(reason);
        }
    }
}

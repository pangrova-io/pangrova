package org.pangrova.ai.http.embedding;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Base64;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import javax.imageio.ImageIO;
import javax.imageio.stream.MemoryCacheImageInputStream;
import org.pangrova.ai.api.capability.AiCapabilityDescriptor;
import org.pangrova.ai.api.embedding.BlobReference;
import org.pangrova.ai.api.embedding.EmbeddingBatchRequest;
import org.pangrova.ai.api.embedding.EmbeddingBatchResult;
import org.pangrova.ai.api.embedding.EmbeddingProvider;
import org.pangrova.ai.api.enums.AiFailureCategory;
import org.pangrova.ai.api.enums.AiOperation;
import org.pangrova.ai.api.enums.EmbeddingPurpose;
import org.pangrova.ai.api.enums.Modality;
import org.pangrova.ai.api.exception.AiInvocationException;
import org.pangrova.ai.api.invocation.AiProviderCallContext;
import org.pangrova.ai.api.model.AiModelDescriptor;
import org.pangrova.ai.api.model.AiModelIdentity;
import org.pangrova.ai.http.AiHttpTransport;
import org.pangrova.common.crypto.Sha256Digests;

/** One governed POST per homogeneous batch; no URL ingestion, truncation or hidden retries. */
public final class SharedSpaceEmbeddingProvider implements EmbeddingProvider {
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final long MAX_PIXELS = 16_000_000;
    /** Exact endpoint dialect. A revision is required for the local immutable model contract. */
    public record WireModel(String providerModel, int dimension, long maxImageBytes,
                            Set<Modality> modalities, String revisionSha256) {
        public WireModel {
            if (providerModel == null || providerModel.isBlank() || dimension <= 0 || maxImageBytes <= 0
                    || modalities == null || !modalities.equals(Set.of(Modality.TEXT, Modality.IMAGE))
                    || (revisionSha256 != null && !revisionSha256.matches("[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("Invalid shared-space wire contract");
            }
            modalities = Set.copyOf(modalities);
        }
    }

    private final WireModel wire;
    private final AiModelDescriptor model;
    private final String credential;
    private final Function<BlobReference, byte[]> loader;
    private final HttpClient client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10)).followRedirects(HttpClient.Redirect.NEVER).build();
    private final AiCapabilityDescriptor capability;
    private final Duration timeout;
    private final long intervalNanos;
    private final AtomicLong lastRequest = new AtomicLong(System.nanoTime());

    public SharedSpaceEmbeddingProvider(AiModelDescriptor model, String credential,
            Function<BlobReference, byte[]> loader, WireModel wire) {
        this.wire = java.util.Objects.requireNonNull(wire);
        this.model = model;
        this.credential = credential;
        this.loader = loader;
        this.capability = model.requireCapability(AiOperation.EMBEDDING, model.version());
        timeout = Duration.ofSeconds(Long.parseLong(model.properties().get("timeout-seconds")));
        intervalNanos = Math.max(1L, (long) (1_000_000_000d
                / Double.parseDouble(model.properties().get("max-requests-per-second"))));
    }

    @Override public Set<EmbeddingPurpose> supportedPurposes() { return Set.of(EmbeddingPurpose.values()); }
    @Override public int dimensions() { return wire.dimension(); }
    @Override public String modelName() { return model.name(); }
    @Override public String modelVersion() { return model.version(); }
    @Override public byte[] modelSignatureSha256() { return AiModelIdentity.signatureSha256(model); }
    @Override public int maxBatchSize() { return capability.maxBatchSize(); }
    @Override public Set<Modality> supportedModalities() { return wire.modalities(); }
    @Override public Set<AiCapabilityDescriptor> capabilities() { return Set.of(capability); }
    @Override public AiCapabilityDescriptor.ResourceLimits resourceLimits() { return capability.resourceLimits(); }

    @Override
    public EmbeddingBatchResult embed(EmbeddingBatchRequest batch) {
        if (AiProviderCallContext.currentAttemptAdmission().isEmpty()) {
            throw failure(AiFailureCategory.AUTHORIZATION, "Shared-space embedding requires governed task admission");
        }
        if (batch.inputs().size() > maxBatchSize()) {
            throw failure(AiFailureCategory.BUDGET_EXCEEDED, "Shared-space embedding batch exceeds configured bound");
        }
        byte[] body = encode(batch);
        waitForRateLimit();
        var request = HttpRequest.newBuilder(model.endpoint())
                .timeout(AiProviderCallContext.remainingTimeout(timeout))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body));
        if (!credential.isBlank()) {
            request.header("Authorization", "Bearer " + credential);
        }
        try {
            var response = AiHttpTransport.send(client, request.build());
            if (response.statusCode() != 200) {
                throw responseFailure(response.statusCode());
            }
            if (response.body().getBytes(StandardCharsets.UTF_8).length
                    > resourceLimits().requestConstraints().maxResponseBytes()) {
                throw failure(AiFailureCategory.BUDGET_EXCEEDED, "Shared-space embedding response exceeds configured bound");
            }
            return parse(response.body(), batch.inputs().size(), wire,
                    response.headers().firstValue("x-request-id").orElse(""));
        } catch (IOException e) {
            throw failure(AiFailureCategory.PROVIDER_OUTCOME_UNCERTAIN, "Shared-space embedding POST outcome unknown");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw failure(AiFailureCategory.PROVIDER_OUTCOME_UNCERTAIN, "Shared-space embedding POST interrupted");
        }
    }

    private byte[] encode(EmbeddingBatchRequest batch) {
        long requestLimit = resourceLimits().requestConstraints().maxRequestBytes();
        long mediaBytes = 0;
        long estimatedBytes = 0;
        // Check entire batch before resolving any FILE reference or building base64 buffers.
        for (var input : batch.inputs()) {
            if (input instanceof EmbeddingBatchRequest.BlobInput blob) {
                BlobReference ref = blob.reference();
                if (!Set.of("image/png", "image/jpeg").contains(ref.mimeType()) || ref.size() <= 0
                        || ref.size() > wire.maxImageBytes()) {
                    throw failure(AiFailureCategory.CONTENT_REJECTED, "Shared-space embedding accepts bounded PNG/JPEG FILE inputs");
                }
                mediaBytes += ref.size();
                estimatedBytes += 4 * ((ref.size() + 2) / 3);
            } else if (input instanceof EmbeddingBatchRequest.TextInput text) {
                // Each UTF-16 code unit needs at most six JSON-escaped bytes.
                estimatedBytes += 6L * text.text().length();
            }
            if (mediaBytes > resourceLimits().maxMediaBytes() || estimatedBytes > requestLimit) {
                throw failure(AiFailureCategory.BUDGET_EXCEEDED, "Shared-space embedding input exceeds configured bound");
            }
        }
        ObjectNode root = JSON.createObjectNode();
        root.put("model", wire.providerModel());
        if (wire.revisionSha256() != null) {
            root.put("revision_sha256", wire.revisionSha256());
        }
        root.put("truncation", false);
        if (batch.purpose() != EmbeddingPurpose.RAW) {
            root.put("input_type", batch.purpose().name().toLowerCase(Locale.ROOT));
        }
        var inputs = root.putArray("inputs");
        for (var input : batch.inputs()) {
            var item = inputs.addObject().putArray("content").addObject();
            if (input instanceof EmbeddingBatchRequest.TextInput text) {
                item.put("type", "text").put("text", text.text());
            } else if (input instanceof EmbeddingBatchRequest.BlobInput blob) {
                AiProviderCallContext.remainingTimeout(timeout);
                var reference = blob.reference();
                byte[] data = loader.apply(reference);
                if (data == null || data.length != reference.size()
                        || !Sha256Digests.matchesSha256(data, reference.checksum())) {
                    throw failure(AiFailureCategory.CONTENT_REJECTED, "Shared-space embedding FILE integrity mismatch");
                }
                validateImage(data, reference.mimeType());
                item.put("type", "image_base64").put("image_base64",
                        "data:" + reference.mimeType() + ";base64," + Base64.getEncoder().encodeToString(data));
            }
        }
        try {
            byte[] encoded = JSON.writeValueAsBytes(root);
            if (encoded.length > requestLimit) {
                throw failure(AiFailureCategory.BUDGET_EXCEEDED, "Shared-space embedding encoded request exceeds configured bound");
            }
            return encoded;
        } catch (IOException e) {
            throw failure(AiFailureCategory.INVALID_REQUEST, "Shared-space embedding request encoding failed");
        }
    }

    private static void validateImage(byte[] bytes, String mime) {
        try (var input = new MemoryCacheImageInputStream(new ByteArrayInputStream(bytes))) {
            var readers = ImageIO.getImageReaders(input);
            if (!readers.hasNext()) {
                throw failure(AiFailureCategory.CONTENT_REJECTED, "Shared-space embedding image format invalid");
            }
            var reader = readers.next();
            try {
                String format = reader.getFormatName().toLowerCase(Locale.ROOT);
                if (!mime.equals(format.equals("png") ? "image/png" : format.equals("jpeg")
                        ? "image/jpeg" : "")) {
                    throw failure(AiFailureCategory.CONTENT_REJECTED, "Shared-space embedding image MIME mismatch");
                }
                reader.setInput(input, true, true);
                int width = reader.getWidth(0);
                int height = reader.getHeight(0);
                if (width <= 0 || height <= 0 || (long) width * height > MAX_PIXELS) {
                    throw failure(AiFailureCategory.CONTENT_REJECTED, "Shared-space embedding image pixel bound exceeded");
                }
            } finally {
                reader.dispose();
            }
        } catch (IOException e) {
            throw failure(AiFailureCategory.CONTENT_REJECTED, "Shared-space embedding image header invalid");
        }
    }

    public static EmbeddingBatchResult parse(String response, int count, WireModel wire, String requestId) {
        try {
            JsonNode root = JSON.readTree(response);
            if (root == null || !"list".equals(root.path("object").asText())
                    || !wire.providerModel().equals(root.path("model").asText())
                    || (wire.revisionSha256() != null && !wire.revisionSha256().equals(root.path("revision_sha256").asText()))
                    || !root.path("data").isArray() || root.path("data").size() != count) {
                throw invalidResponse();
            }
            float[][] vectors = new float[count][];
            for (JsonNode item : root.path("data")) {
                JsonNode index = item.path("index");
                JsonNode values = item.path("embedding");
                if (!"embedding".equals(item.path("object").asText()) || !index.isIntegralNumber()
                        || !index.canConvertToInt() || index.intValue() < 0 || index.intValue() >= count
                        || vectors[index.intValue()] != null || !values.isArray()
                        || values.size() != wire.dimension()) {
                    throw invalidResponse();
                }
                float[] vector = new float[wire.dimension()];
                double squaredNorm = 0;
                for (int i = 0; i < vector.length; i++) {
                    JsonNode value = values.get(i);
                    if (!value.isNumber() || !Float.isFinite(vector[i] = value.floatValue())) {
                        throw invalidResponse();
                    }
                    squaredNorm += (double) vector[i] * vector[i];
                }
                // The revision-bound local CLIP protocol promises normalized FP32 projections.
                if (wire.revisionSha256() != null && Math.abs(squaredNorm - 1.0) > 0.001) {
                    throw invalidResponse();
                }
                vectors[index.intValue()] = vector;
            }
            return new EmbeddingBatchResult(Arrays.asList(vectors), requestId);
        } catch (IOException e) {
            throw invalidResponse();
        }
    }

    private void waitForRateLimit() {
        while (true) {
            long now = System.nanoTime();
            long last = lastRequest.get();
            long elapsed = now - last;
            if (elapsed >= intervalNanos) {
                if (lastRequest.compareAndSet(last, now)) {
                    return;
                }
            } else {
                try {
                    Thread.sleep(AiProviderCallContext.remainingWaitMillis(
                            Math.max(1, (intervalNanos - elapsed) / 1_000_000)));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw failure(AiFailureCategory.TIMEOUT, "Shared-space embedding rate-limit wait interrupted");
                }
            }
        }
    }

    private static AiInvocationException responseFailure(int status) {
        AiFailureCategory category = switch (status) {
            case 400, 413, 422 -> AiFailureCategory.INVALID_REQUEST;
            case 401, 403 -> AiFailureCategory.AUTHENTICATION;
            case 429 -> AiFailureCategory.RATE_LIMIT;
            default -> AiFailureCategory.PROVIDER_OUTCOME_UNCERTAIN;
        };
        return failure(category, "Shared-space embedding HTTP status " + status);
    }

    private static AiInvocationException invalidResponse() {
        return failure(AiFailureCategory.PROVIDER_RESPONSE_INVALID, "Shared-space embedding response violates embedding contract");
    }

    private static AiInvocationException failure(AiFailureCategory category, String message) {
        return new AiInvocationException(category, false, message);
    }
}

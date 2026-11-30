package org.pangrova.ai.provider.voyage;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.imageio.ImageIO;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.api.capability.AiCapabilityDescriptor;
import org.pangrova.ai.api.embedding.BlobReference;
import org.pangrova.ai.api.embedding.EmbeddingBatchRequest;
import org.pangrova.ai.api.enums.*;
import org.pangrova.ai.api.exception.AiInvocationException;
import org.pangrova.ai.api.invocation.*;
import org.pangrova.ai.api.model.AiModelDescriptor;
import org.pangrova.common.crypto.Sha256Digests;
import static org.junit.jupiter.api.Assertions.*;

class VoyageEmbeddingProviderTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void actualHttpDialectUsesImageBytesAndNativeSemanticPurpose() throws Exception {
        var seen = new AtomicReference<com.fasterxml.jackson.databind.JsonNode>();
        var requests = new AtomicInteger();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/multimodalembeddings", exchange -> {
            try (exchange) {
                requests.incrementAndGet();
                var body = JSON.readTree(exchange.getRequestBody());
                seen.set(body);
                var reply = response(body.path("inputs").size());
                byte[] bytes = JSON.writeValueAsBytes(reply);
                exchange.getResponseHeaders().add("x-request-id", "fixture-request");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        server.start();
        try {
            byte[] image = png();
            String sha = Sha256Digests.sha256Hex(image);
            // The reference is opaque; the fixture supplies bytes only through the governed resolver.
            var ref = new BlobReference("pangrova-blob://v2/" + "a".repeat(64) + "/"
                    + "b".repeat(64) + "/" + sha, "image/png", image.length, sha);
            var loaderCalls = new AtomicInteger();
            var model = model(server.getAddress().getPort());
            var provider = new VoyageProviderFactory().createEmbedding(model, "", Optional.of(ignored -> {
                loaderCalls.incrementAndGet();
                return image;
            }));
            var vectors = governed(() -> provider.embed(EmbeddingBatchRequest.text(
                    EmbeddingPurpose.QUERY, List.of("cat", "dog"))));
            assertEquals(2, vectors.vectors().size());
            assertEquals(1f, vectors.vectors().get(0)[0]);
            assertEquals(2f, vectors.vectors().get(1)[0]);
            assertEquals("query", seen.get().path("input_type").asText());
            assertFalse(seen.get().path("truncation").asBoolean(true));
            assertEquals("cat", seen.get().path("inputs").get(0).path("content").get(0).path("text").asText());
            var img = governed(() -> provider.embed(EmbeddingBatchRequest.blob(
                    EmbeddingPurpose.DOCUMENT, List.of(ref))));
            assertEquals("fixture-request", img.providerRequestId());
            assertEquals("document", seen.get().path("input_type").asText());
            var item = seen.get().path("inputs").get(0).path("content").get(0);
            assertEquals("image_base64", item.path("type").asText());
            assertEquals("data:image/png;base64," + java.util.Base64.getEncoder().encodeToString(image),
                    item.path("image_base64").asText());
            assertFalse(seen.get().toString().contains(ref.uri()));
            assertEquals(1, loaderCalls.get());
            assertThrows(AiInvocationException.class, () -> provider.embed(EmbeddingBatchRequest.blob(
                    EmbeddingPurpose.DOCUMENT, List.of(ref))));
            assertEquals(1, loaderCalls.get());
            assertEquals(2, requests.get());
            var corrupt = new VoyageProviderFactory().createEmbedding(model, "", Optional.of(ignored -> new byte[1]));
            assertEquals(AiFailureCategory.CONTENT_REJECTED, assertThrows(AiInvocationException.class,
                    () -> governed(() -> corrupt.embed(EmbeddingBatchRequest.blob(
                            EmbeddingPurpose.DOCUMENT, List.of(ref))))).category());
            assertEquals(2, requests.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void rejectsNonFiniteWrongDimensionWrongIdentityAndDuplicatedIndex() {
        var duplicate = response(2);
        ((com.fasterxml.jackson.databind.node.ObjectNode) duplicate.path("data").get(0)).put("index", 0);
        assertThrows(AiInvocationException.class, () -> org.pangrova.ai.http.embedding.SharedSpaceEmbeddingProvider.parse(duplicate.toString(), 2, VoyageProviderFactory.WIRE, ""));
        var wrong = response(1).put("model", "other");
        assertThrows(AiInvocationException.class, () -> org.pangrova.ai.http.embedding.SharedSpaceEmbeddingProvider.parse(wrong.toString(), 1, VoyageProviderFactory.WIRE, ""));
        var malformed = response(1);
        ((com.fasterxml.jackson.databind.node.ArrayNode) malformed.path("data").get(0).path("embedding")).remove(0);
        assertThrows(AiInvocationException.class, () -> org.pangrova.ai.http.embedding.SharedSpaceEmbeddingProvider.parse(malformed.toString(), 1, VoyageProviderFactory.WIRE, ""));
        var overflow = response(1);
        ((com.fasterxml.jackson.databind.node.ArrayNode) overflow.path("data").get(0).path("embedding"))
                .set(0, JSON.getNodeFactory().numberNode(1e100));
        assertThrows(AiInvocationException.class, () -> org.pangrova.ai.http.embedding.SharedSpaceEmbeddingProvider.parse(overflow.toString(), 1, VoyageProviderFactory.WIRE, ""));
    }

    private static com.fasterxml.jackson.databind.node.ObjectNode response(int count) {
        var response = JSON.createObjectNode().put("object", "list").put("model", VoyageProviderFactory.MODEL);
        var data = response.putArray("data");
        for (int i = count - 1; i >= 0; i--) {
            var vector = data.addObject().put("object", "embedding").put("index", i).putArray("embedding");
            for (int j = 0; j < 1024; j++) vector.add(i + 1f);
        }
        return response;
    }

    private static byte[] png() throws Exception {
        var output = new ByteArrayOutputStream();
        ImageIO.write(new BufferedImage(2, 2, BufferedImage.TYPE_INT_RGB), "png", output);
        return output.toByteArray();
    }

    private static <T> T governed(java.util.function.Supplier<T> operation) {
        return AiProviderCallContext.callWith("fixture", Instant.now().plusSeconds(10), bytes -> {
            assertTrue(bytes <= 100_000);
            return new PhysicalAttempt() {
                long response;
                public void acceptResponseBytes(long bytes) { response += bytes; assertTrue(response <= 100_000); }
                public ExchangeRegistration registerExchange(ClientExchange exchange) { return () -> {}; }
                public void close() {}
            };
        }, operation);
    }

    private static AiModelDescriptor model(int port) {
        var limits = new AiCapabilityDescriptor.ResourceLimits(
                new org.pangrova.ai.api.capability.AiRequestConstraints(1000, 0, 100_000, 100_000),
                100_000, 1, 10, 10);
        var capability = new AiCapabilityDescriptor("embedding:vision", "deployment-1",
                AiOperation.EMBEDDING, List.of(new AiCapabilityDescriptor.Signature("VECTOR", List.of("VARCHAR")),
                        new AiCapabilityDescriptor.Signature("VECTOR", List.of("FILE"))),
                Set.of(AiExecutionMode.SCALAR), Set.of(Modality.TEXT, Modality.IMAGE), 4,
                limits, false, AiCapabilityDescriptor.RetryPolicy.noRetry(), Set.of("AI_MODEL_USAGE", "AI_MEDIA_EGRESS"));
        return new AiModelDescriptor("vision", "deployment-1", "voyage-multimodal",
                URI.create("http://127.0.0.1:" + port + "/v1/multimodalembeddings"), "", List.of(capability), true,
                Map.of("authentication", "none", "provider-model", VoyageProviderFactory.MODEL,
                        "embedding-dimension", "1024", "query-prefix", "", "document-prefix", "",
                        "timeout-seconds", "5", "max-requests-per-second", "100"));
    }
}

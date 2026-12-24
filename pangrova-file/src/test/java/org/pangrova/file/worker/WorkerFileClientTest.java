package org.pangrova.file.worker;

import org.pangrova.file.api.access.FileAccessGrant;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.filesystem.api.object.FileDeleteCondition;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.file.api.access.FileUrlClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerFileClientTest {

    private static final String SECRET = "worker-file-client-secret";

    private final ObjectMapper mapper = JsonMapperFactory.create();
    private HttpServer server;
    private volatile boolean fail;
    private volatile String presignResponse = "{\"url\":\"https://storage.example/a.jpg?sig=x\","
            + "\"expiresAtEpochMillis\":1234}";
    private volatile String listReply = listingJson();
    private volatile Map<String, Object> received;
    private volatile String receivedAuth;
    private volatile String receivedMethod;
    private volatile String receivedContentType;
    private volatile String receivedQuery;

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        com.sun.net.httpserver.HttpHandler list = exchange -> {
            receivedAuth = exchange.getRequestHeaders().getFirst("X-Internal-Auth");
            received = mapper.readValue(exchange.getRequestBody().readAllBytes(), Map.class);
            int status = fail ? 503 : 200;
            byte[] body = (fail ? "{}" : listReply).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        };
        server.createContext("/v1/file-space/list", list);
        server.createContext("/v1/file-space/lookup", list);
        server.createContext("/v1/file-space/object", exchange -> {
            receivedQuery = exchange.getRequestURI().getRawQuery();
            receivedMethod = exchange.getRequestMethod();
            receivedContentType = exchange.getRequestHeaders().getFirst("Content-Type");
            receivedAuth = exchange.getRequestHeaders().getFirst("X-Internal-Auth");
            received = mapper.readValue(exchange.getRequestBody().readAllBytes(), Map.class);
            int status = fail ? 503 : 204;
            exchange.sendResponseHeaders(status, -1);
            exchange.close();
        });
        server.createContext("/v1/file-space/presign", exchange -> {
            receivedAuth = exchange.getRequestHeaders().getFirst("X-Internal-Auth");
            received = mapper.readValue(exchange.getRequestBody().readAllBytes(), Map.class);
            int status = fail ? 503 : 200;
            byte[] body = (fail ? "{}" : presignResponse).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
    }

    @AfterEach
    void tearDown() {
        server.stop(0);
    }

    private static void delayResponse(long millis) throws IOException {
        var elapsed = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CompletableFuture.delayedExecutor(millis, java.util.concurrent.TimeUnit.MILLISECONDS)
                .execute(elapsed::countDown);
        try {
            assertThat(elapsed.await(millis + 5000, java.util.concurrent.TimeUnit.MILLISECONDS)).isTrue();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Delayed HTTP fixture interrupted", interrupted);
        }
    }

    @Test
    void retainedProofAndWindowRejectLateResponseAndExpiredGrantBeforeSend() throws Exception {
        var revision = new org.pangrova.common.file.ExactObjectRevision(
                org.pangrova.common.enums.StorageType.S3, "a".repeat(64), "stage/media.bin", "fixed-v1", 3);
        var hash = org.pangrova.common.crypto.Sha256Digests.sha256Hex(new byte[]{1, 2, 3});
        var challenge = new org.pangrova.file.api.access.StageObjectRetention.Challenge(
                revision, hash, System.currentTimeMillis() + 120_000);
        var window = new org.pangrova.file.api.access.StageObjectRetention.Window(0, 3);
        var proof = new org.pangrova.file.api.access.StageObjectRetention.Proof(
                challenge, challenge.retainThroughEpochMillis());
        var joined = new org.pangrova.file.api.access.StageObjectRetention.JoinedWindow(
                challenge, window, new byte[]{1, 2, 3}, hash);
        var mode = new java.util.concurrent.atomic.AtomicReference<>("normal");
        var observed = new java.util.concurrent.atomic.AtomicInteger();
        var disconnected = new java.util.concurrent.atomic.AtomicReference<>(
                new java.util.concurrent.CountDownLatch(1));
        var handlerFinished = new java.util.concurrent.atomic.AtomicReference<>(
                new java.util.concurrent.CountDownLatch(1));
        java.util.function.Function<byte[], com.sun.net.httpserver.HttpHandler> handler = payload -> exchange -> {
            String responseMode = mode.get();
            var completion = handlerFinished.get();
            var stopped = disconnected.get();
            try (exchange) {
                observed.incrementAndGet();
                if ("headers".equals(responseMode)) {
                    delayResponse(800);
                }
                exchange.sendResponseHeaders(200, payload.length);
                if ("body".equals(responseMode)) {
                    for (int i = 0; i < payload.length; i += 8) {
                        exchange.getResponseBody().write(payload, i, Math.min(8, payload.length - i));
                        exchange.getResponseBody().flush();
                        delayResponse(30);
                    }
                } else {
                    exchange.getResponseBody().write(payload);
                }
            } catch (IOException failure) {
                stopped.countDown();
            } finally {
                completion.countDown();
            }
        };
        server.createContext("/v1/file-space/retention-window", handler.apply(mapper.writeValueAsBytes(joined)));
        server.createContext("/v1/file-space/retention-proof", handler.apply(mapper.writeValueAsBytes(proof)));
        var client = client();
        String worker = grant().workerUrl();
        // Positive receipt identities through the actual HTTP client.
        assertThat(client.requireRetention(new FileAccessGrant(worker, "descriptor", "signature",
                "retention_proof", "media.bin", System.currentTimeMillis() + 5000), challenge)).isEqualTo(proof);
        assertThat(client.readRetentionWindow(new FileAccessGrant(worker, "descriptor", "signature",
                "retention_window", "media.bin", System.currentTimeMillis() + 5000), challenge, window).bytes())
                .containsExactly(1, 2, 3);
        var delayedHeaders = (org.junit.jupiter.api.function.Executable) () -> {
            mode.set("headers");
            handlerFinished.set(new java.util.concurrent.CountDownLatch(1));
            long started = System.nanoTime();
            try {
                assertThatThrownBy(() -> client.readRetentionWindow(
                        new FileAccessGrant(worker, "descriptor", "signature",
                        "retention_window", "media.bin", System.currentTimeMillis() + 350), challenge, window))
                        .isInstanceOfSatisfying(PangrovaException.class, failure ->
                                assertThat(failure.getErrorCode())
                                        .isEqualTo(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED));
                assertThat(java.time.Duration.ofNanos(System.nanoTime() - started))
                        .isLessThan(java.time.Duration.ofMillis(750));
            } finally {
                assertThat(handlerFinished.get().await(3, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            }
        };
        var delayedBody = (org.junit.jupiter.api.function.Executable) () -> {
            mode.set("body");
            disconnected.set(new java.util.concurrent.CountDownLatch(1));
            handlerFinished.set(new java.util.concurrent.CountDownLatch(1));
            long started = System.nanoTime();
            try {
                assertThatThrownBy(() -> client.readRetentionWindow(
                        new FileAccessGrant(worker, "descriptor", "signature",
                        "retention_window", "media.bin", System.currentTimeMillis() + 350), challenge, window))
                        .isInstanceOf(PangrovaException.class);
                assertThat(java.time.Duration.ofNanos(System.nanoTime() - started))
                        .isLessThan(java.time.Duration.ofMillis(750));
                assertThat(disconnected.get().await(3, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            } finally {
                assertThat(handlerFinished.get().await(3, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            }
        };
        var delayedProof = (org.junit.jupiter.api.function.Executable) () -> {
            mode.set("body");
            disconnected.set(new java.util.concurrent.CountDownLatch(1));
            handlerFinished.set(new java.util.concurrent.CountDownLatch(1));
            try {
                assertThatThrownBy(() -> client.requireRetention(new FileAccessGrant(worker, "descriptor", "signature",
                        "retention_proof", "media.bin", System.currentTimeMillis() + 350), challenge))
                        .isInstanceOf(PangrovaException.class);
                assertThat(disconnected.get().await(3, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            } finally {
                assertThat(handlerFinished.get().await(3, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            }
        };
        var expiredBeforeSend = (org.junit.jupiter.api.function.Executable) () -> {
            mode.set("normal");
            int before = observed.get();
            assertThatThrownBy(() -> client.readRetentionWindow(
                        new FileAccessGrant(worker, "descriptor", "signature",
                    "retention_window", "media.bin", System.currentTimeMillis() - 1), challenge, window))
                    .isInstanceOf(PangrovaException.class);
            assertThat(observed).hasValue(before);
        };
        org.junit.jupiter.api.Assertions.assertAll(expiredBeforeSend, delayedHeaders, delayedBody, delayedProof);
        mode.set("normal");
        assertThat(client.readRetentionWindow(new FileAccessGrant(worker, "descriptor", "signature",
                "retention_window", "media.bin", System.currentTimeMillis() + 5000), challenge, window).bytes())
                .containsExactly(1, 2, 3);
    }

    @Test
    void expiredRetainedExchangeDoesNotCancelAnotherOriginalWorker() throws Exception {
        var revision = new org.pangrova.common.file.ExactObjectRevision(
                org.pangrova.common.enums.StorageType.S3, "a".repeat(64), "stage/media.bin", "fixed-v1", 3);
        var hash = org.pangrova.common.crypto.Sha256Digests.sha256Hex(new byte[]{1, 2, 3});
        var challenge = new org.pangrova.file.api.access.StageObjectRetention.Challenge(
                revision, hash, System.currentTimeMillis() + 120_000);
        var window = new org.pangrova.file.api.access.StageObjectRetention.Window(0, 3);
        byte[] payload = mapper.writeValueAsBytes(new org.pangrova.file.api.access.StageObjectRetention.JoinedWindow(
                challenge, window, new byte[]{1, 2, 3}, hash));
        var started = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        server.createContext("/v1/file-space/retention-window", exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(200, payload.length);
                exchange.getResponseBody().write(payload, 0, 1);
                exchange.getResponseBody().flush();
                started.countDown();
                release.await(5, java.util.concurrent.TimeUnit.SECONDS);
                exchange.getResponseBody().write(payload, 1, payload.length - 1);
            } catch (IOException disconnected) {
                // Exact response intentionally cancelled.
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        var second = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        second.createContext("/v1/file-space/retention-window", exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(200, payload.length);
                exchange.getResponseBody().write(payload);
            }
        });
        second.start();
        try {
            WorkerFileClient client = client();
            var slow = java.util.concurrent.CompletableFuture.supplyAsync(() -> client.readRetentionWindow(
                    new FileAccessGrant(grant().workerUrl(), "first", "signature", "retention_window",
                            "media.bin", System.currentTimeMillis() + 800), challenge, window));
            assertThat(started.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            String secondOrigin = "http://127.0.0.1:" + second.getAddress().getPort();
            assertThat(client.readRetentionWindow(new FileAccessGrant(secondOrigin, "second", "signature",
                    "retention_window", "media.bin", System.currentTimeMillis() + 5000), challenge, window).bytes())
                    .containsExactly(1, 2, 3);
            assertThatThrownBy(() -> slow.orTimeout(2, java.util.concurrent.TimeUnit.SECONDS).join())
                    .isInstanceOf(java.util.concurrent.CompletionException.class)
                    .hasCauseInstanceOf(PangrovaException.class);
        } finally {
            release.countDown();
            second.stop(0);
        }
    }

    @Test
    void exactHeadCannotAcceptReceiptsAfterOriginalGrantExpiry() throws IOException {
        verifyExpiredExactGrant(false);
    }

    @Test
    void exactLookupCannotAcceptReceiptsAfterOriginalGrantExpiry() throws IOException {
        verifyExpiredExactGrant(true);
    }

    private void verifyExpiredExactGrant(boolean lookup) throws IOException {
        var clock = new java.util.concurrent.atomic.AtomicLong(1_000);
        var expire = new java.util.concurrent.atomic.AtomicBoolean();
        var requests = new java.util.concurrent.atomic.AtomicInteger();
        byte[] stat = mapper.writeValueAsBytes(new org.pangrova.filesystem.api.object.FileStat(
                "images/a.jpg", 10, java.time.Instant.EPOCH, "etag", "image/jpeg", "v1", null, "v1"));
        byte[] listing = listingJson().getBytes(StandardCharsets.UTF_8);
        java.util.function.Function<byte[], com.sun.net.httpserver.HttpHandler> reply = payload -> exchange -> {
            try (exchange) {
                requests.incrementAndGet();
                if (expire.get()) clock.set(2_000);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, payload.length);
                exchange.getResponseBody().write(payload);
            }
        };
        server.createContext("/v1/file-space/head", reply.apply(stat));
        server.removeContext("/v1/file-space/lookup");
        server.createContext("/v1/file-space/lookup", reply.apply(listing));
        var client = new WorkerFileClient(HttpClient.newHttpClient(), SECRET, clock::get);
        var exact = new FileAccessGrant(grant().workerUrl(), "descriptor", "signature",
                "head", "images/a.jpg", 2_000);
        java.util.function.Supplier<String> observation = lookup
                ? () -> client.list(exact, null).files().get(0).providerVersion()
                : () -> client.head(exact).immutableVersionId();
        assertThat(observation.get()).isEqualTo("v1");
        expire.set(true);
        assertThatThrownBy(observation::get).isInstanceOf(PangrovaException.class);
        int count = requests.get();
        assertThat(requests).hasValue(2);
        assertThatThrownBy(observation::get).isInstanceOf(PangrovaException.class);
        assertThat(requests).hasValue(count);
    }

    @Test
    void exactSelectionRejectsChildrenCursorsAndUnprovenAbsence() {
        var grant = new FileAccessGrant(grant().workerUrl(), "descriptor", "signature", "head", "images/a.jpg", System.currentTimeMillis() + 5000);
        var client = client();
        assertThat(client.list(grant, null).files()).singleElement().satisfies(file ->
                assertThat(file.providerVersion()).isEqualTo("v1"));
        assertThat(received.get("pageSize")).isEqualTo(1);
        assertThatThrownBy(() -> client.list(grant, "next")).isInstanceOf(IllegalArgumentException.class);
        listReply = listingJson().replace("a.jpg", "a.jpg/child");
        assertThatThrownBy(() -> client.list(grant, null)).isInstanceOf(PangrovaException.class);
        listReply = "{\"files\":[],\"nextPageToken\":\"continue\"}";
        assertThatThrownBy(() -> client.list(grant, null)).isInstanceOf(PangrovaException.class);
        fail = true;
        assertThatThrownBy(() -> client.list(grant, null)).isInstanceOf(PangrovaException.class);
    }

    @Test
    void postsTheSignedGrantAndParsesTheListing() {
        FileListing listing = client().list(grant(), "page-2", 250);

        assertThat(listing.files()).singleElement().satisfies(file -> {
            assertThat(file.path()).isEqualTo("images/a.jpg");
            assertThat(file.size()).isEqualTo(10);
            assertThat(file.md5()).isNull();
        });
        assertThat(receivedAuth).isEqualTo(SECRET);
        assertThat(received).containsEntry("descriptor", "descriptor-value")
                .containsEntry("signature", "signature-value")
                .containsEntry("pageToken", "page-2")
                .containsEntry("pageSize", 250);
    }

    @Test
    void invalidWorkerPagesCannotAuthorizeDirectoryPublicationOrStageRemoval() {
        var client = client();
        for (String reply : java.util.List.of(
                listingJson().replace("images/a.jpg", "images-backup/a.jpg"),
                listingJson().replace("images/a.jpg", "images/../a.jpg"),
                listingJson().replace("\"nextPageToken\":null", "\"nextPageToken\":\"prior\""),
                listingJson().replace(",\"nextPageToken\":null", ""),
                listingJson().replace("\"nextPageToken\":null", "\"nextPageToken\":false"),
                listingJson().replace("\"files\":", "\"files\":[],\"files\":"),
                listingJson().replace("\"size\":10", "\"size\":\"10\""),
                listingJson() + "{}")) {
            listReply = reply;
            assertThatThrownBy(() -> client.list(grant(), "prior", 1))
                    .as("Rejected page %s", reply)
                    .isInstanceOfSatisfying(PangrovaException.class, failure ->
                            assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE));
        }
    }

    @Test
    void rejectsDuplicateKeysAndRowsAboveTheRequestedLimit() throws Exception {
        var file = mapper.readTree(listingJson()).path("files").get(0).toString();
        listReply = "{\"files\":[" + file + "," + file + "],\"nextPageToken\":null}";
        assertThatThrownBy(() -> client().list(grant(), null, 2)).isInstanceOf(PangrovaException.class);
        listReply = "{\"files\":[" + file + "," + file.replace("a.jpg", "b.jpg") + "],\"nextPageToken\":null}";
        assertThatThrownBy(() -> client().list(grant(), null, 1)).isInstanceOf(PangrovaException.class);
    }

    @Test
    void deletesWithTheVersionPreconditionInTheBody() {
        client().delete(grant(), new FileDeleteCondition("v1", null));

        assertThat(receivedMethod).isEqualTo("DELETE");
        assertThat(receivedQuery).isEqualTo("descriptor=descriptor-value&signature=signature-value");
        assertThat(receivedContentType).isEqualTo("application/json");
        assertThat(receivedAuth).isEqualTo(SECRET);
        assertThat(received).containsEntry("expectedVersion", "v1").containsEntry("listedEtag", null).hasSize(2);
    }

    @Test
    void forwardsListingValidatorsWithoutCastingThemToVersions() {
        client().delete(grant(), new FileDeleteCondition(null, "multipart-3"));
        assertThat(received).containsEntry("expectedVersion", null)
                .containsEntry("listedEtag", "multipart-3").hasSize(2);
    }

    @Test
    void deleteFailureSurfacesAsStorageUnavailable() {
        fail = true;

        assertThatThrownBy(() -> client().delete(grant(), new FileDeleteCondition(null, "etag")))
                .isInstanceOfSatisfying(PangrovaException.class, failure ->
                        assertThat(failure.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE));
    }

    @Test
    void presignExchangesTheGrantForAProviderUrl() {
        FileUrlClient.FileUrl url = client().presign(grant(), true, 600);

        assertThat(url.url()).isEqualTo("https://storage.example/a.jpg?sig=x");
        assertThat(url.expiresAtEpochMillis()).isEqualTo(1234);
        assertThat(receivedAuth).isEqualTo(SECRET);
        assertThat(received).containsEntry("descriptor", "descriptor-value")
                .containsEntry("signature", "signature-value")
                .containsEntry("read", true)
                .containsEntry("ttlSeconds", 600);
    }

    @Test
    void presignFailureSurfacesAsStorageUnavailable() {
        fail = true;

        assertThatThrownBy(() -> client().presign(grant(), false, 600))
                .isInstanceOfSatisfying(PangrovaException.class, failure ->
                        assertThat(failure.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE));
    }

    @Test
    void invalidReceiptsFailWithoutRetainingCredentialBearingParseDiagnostics() {
        String credential = "secret-provider-signature";
        for (String payload : java.util.List.of("null", "{}", "{\"url\":\"\",\"expiresAtEpochMillis\":1234}",
                "{\"url\":\"https://storage.example/?sig=" + credential + "\",\"expiresAtEpochMillis\":0}",
                "{\"url\":\"https://storage.example/?sig=" + credential
                        + "\",\"expiresAtEpochMillis\":\"" + credential + "\"}")) {
            presignResponse = payload;
            assertThatThrownBy(() -> client().presign(grant(), true, 600))
                    .isInstanceOfSatisfying(PangrovaException.class, failure -> {
                        assertThat(failure.getErrorCode()).isEqualTo(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE);
                        assertThat(failure.getMessage()).isEqualTo("Worker presign response is invalid");
                        assertThat(failure.getCause()).isNull();
                        var trace = new java.io.StringWriter();
                        failure.printStackTrace(new java.io.PrintWriter(trace));
                        assertThat(trace.toString()).doesNotContain(credential);
                    });
        }
    }

    @Test
    void workerFailureSurfacesAsStorageUnavailable() {
        fail = true;

        assertThatThrownBy(() -> client().list(grant(), null))
                .isInstanceOfSatisfying(PangrovaException.class, failure ->
                        assertThat(failure.getErrorCode())
                                .isEqualTo(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE));
    }

    private WorkerFileClient client() {
        return new WorkerFileClient(HttpClient.newHttpClient(), SECRET);
    }

    private FileAccessGrant grant() {
        return new FileAccessGrant(
                "http://127.0.0.1:" + server.getAddress().getPort(),
                "descriptor-value", "signature-value", "list", "images", 0L);
    }

    private static String listingJson() {
        return "{\"files\":[{\"path\":\"images/a.jpg\",\"size\":10,"
                + "\"lastModified\":\"2026-10-25T00:00:00Z\",\"etag\":\"etag\","
                + "\"contentType\":\"image/jpeg\",\"providerVersion\":\"v1\",\"md5\":null}],"
                + "\"nextPageToken\":null}";
    }
}

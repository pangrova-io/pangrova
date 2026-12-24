package org.pangrova.worker.file;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.FileAccessSignature;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.file.api.access.StageObjectRetention;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ProxySelector;
import java.net.http.HttpClient;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.pangrova.file.api.access.FileAccessGrant;
import org.pangrova.file.worker.WorkerFileClient;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;
import org.pangrova.worker.http.endpoint.InternalAuthFilter;
import org.pangrova.worker.http.endpoint.WorkerExceptionMapper;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageObjectRetentionProofTest {
    private static final String SECRET = "stage-retention-fixture";
    private static final String VERSION = "frozen-version-7";
    private static final String KEY = "media.bin";
    private static final byte[] PAYLOAD = "frozen media".getBytes(StandardCharsets.UTF_8);
    private static final Instant HORIZON = Instant.parse("2034-01-01T00:00:00Z");
    private static final Instant RETAINED = Instant.parse("2035-01-01T00:00:00Z");

    @Test
    void proofReadsOnlyTheSignedVersionAndNeitherMutableRetentionNorWrongDigestCanSucceed() throws Exception {
        var requests = java.util.Collections.synchronizedList(new ArrayList<String>());
        var mode = new java.util.concurrent.atomic.AtomicReference<>("COMPLIANCE");
        var physicalSize = new java.util.concurrent.atomic.AtomicLong(PAYLOAD.length);
        var store = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        store.createContext("/", exchange -> {
            try (exchange) {
                String method = exchange.getRequestMethod();
                requests.add(method + " " + exchange.getRequestURI().toASCIIString());
                if (!"123456789012".equals(exchange.getRequestHeaders().getFirst("x-amz-expected-bucket-owner"))) {
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                var headers = exchange.getResponseHeaders();
                headers.set("Last-Modified", "Wed, 01 Jan 2020 00:00:00 GMT");
                headers.set("ETag", "\"original\"");
                headers.set("x-amz-version-id", VERSION);
                headers.set("Content-Length", Long.toString(physicalSize.get()));
                if (method.equals("HEAD")) {
                    headers.set("x-amz-object-lock-mode", mode.get());
                    headers.set("x-amz-object-lock-retain-until-date", RETAINED.toString());
                    exchange.sendResponseHeaders(200, -1);
                } else {
                    if (physicalSize.get() != PAYLOAD.length) {
                        long offset = physicalSize.get() - 4;
                        String tail = offset + "-" + (physicalSize.get() - 1);
                        if (!("bytes=" + tail).equals(exchange.getRequestHeaders().getFirst("Range"))) {
                            exchange.sendResponseHeaders(416, -1);
                            return;
                        }
                        headers.set("Content-Range", "bytes " + tail + "/" + physicalSize.get());
                        headers.set("Content-Length", "4");
                        exchange.sendResponseHeaders(206, 4);
                        exchange.getResponseBody().write(new byte[]{4, 3, 2, 1});
                        return;
                    }
                    boolean isWindow = "bytes=2-5".equals(exchange.getRequestHeaders().getFirst("Range"));
                    byte[] body = isWindow ? java.util.Arrays.copyOfRange(PAYLOAD, 2, 6) : PAYLOAD;
                    String range = isWindow ? "2-5" : "0-" + (PAYLOAD.length - 1);
                    headers.set("Content-Range", "bytes " + range + "/" + PAYLOAD.length);
                    headers.set("Content-Length", Integer.toString(body.length));
                    exchange.sendResponseHeaders(206, body.length);
                    exchange.getResponseBody().write(body);
                }
            }
        });
        store.start();
        String endpoint = "http://127.0.0.1:" + store.getAddress().getPort();
        try (var worker = new FileSpaceFileResource(new ObjectStoreAccessorFactory(List.of(
                new S3ObjectStoreAccessorProvider(AnonymousCredentialsProvider.create()))), SECRET, event -> {})) {
            var descriptor = grant(endpoint, Sha256Digests.sha256Hex(PAYLOAD));
            String encoded = encode(descriptor);
            assertThatThrownBy(() -> worker.retentionProof(encoded, "invalid")).isInstanceOf(PangrovaException.class);
            assertThat(requests).isEmpty();
            assertThatThrownBy(() -> worker.retentionProof(grant(endpoint, "0".repeat(64))))
                    .isInstanceOf(IOException.class).hasMessageContaining("checksum");
            mode.set("GOVERNANCE");
            assertThatThrownBy(() -> worker.retentionProof(descriptor)).isInstanceOf(PangrovaException.class);
            assertThat(requests).hasSize(3);
            requests.clear();
            mode.set("COMPLIANCE");
            var http = HttpClient.newBuilder().proxy(ProxySelector.of(null)).build();
            var config = new ResourceConfig().register(worker).register(new InternalAuthFilter(SECRET))
                    .register(WorkerExceptionMapper.class).register(JacksonFeature.class);
            var context = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
            context.setContextPath("/");
            context.addServlet(new ServletHolder(new ServletContainer(config)), "/*");
            var endpointServer = EmbeddedHttpServerFactory.create(0, context);
            endpointServer.start();
            try {
                var workerBase = "http://127.0.0.1:" + EmbeddedHttpServerFactory.getPort(endpointServer);
                var request = new FileAccessGrant(workerBase, encoded, FileAccessSignature.sign(SECRET, encoded),
                        descriptor.operation(), KEY, descriptor.expiresAtEpochMillis());
                var client = new WorkerFileClient(http, SECRET);
                var proof = client.requireRetention(request, descriptor.retentionChallenge());
                assertThat(proof).isEqualTo(new StageObjectRetention.Proof(
                        descriptor.retentionChallenge(), RETAINED.toEpochMilli()));
                var range = new StageObjectRetention.Window(2, 4);
                var routed = retainedWindow(descriptor, range);
                String retainedEncoded = encode(routed);
                var read = new FileAccessGrant(workerBase, retainedEncoded, FileAccessSignature.sign(SECRET,
                        retainedEncoded), routed.operation(), KEY, routed.expiresAtEpochMillis());
                assertThat(client.readRetentionWindow(read, descriptor.retentionChallenge(), range).bytes())
                        .containsExactly(java.util.Arrays.copyOfRange(PAYLOAD, 2, 6));
                assertThatThrownBy(() -> client.readRetentionWindow(request, descriptor.retentionChallenge(), range))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThat(requests).containsExactly("HEAD /fixture-bucket/stage/media.bin?versionId=" + VERSION,
                        "GET /fixture-bucket/stage/media.bin?versionId=" + VERSION,
                        "HEAD /fixture-bucket/stage/media.bin?versionId=" + VERSION,
                        "GET /fixture-bucket/stage/media.bin?versionId=" + VERSION);

                requests.clear();
                long largeSize = (1L << 32) + 19;
                physicalSize.set(largeSize);
                var oldRevision = descriptor.retentionChallenge().revision();
                var large = new StageObjectRetention.Challenge(
                        new ExactObjectRevision(oldRevision.provider(), oldRevision.scopeSha256(),
                                oldRevision.objectKey(), oldRevision.versionId(), largeSize),
                        descriptor.retentionChallenge().contentSha256(), HORIZON.toEpochMilli());
                assertThatThrownBy(large::requireInlineProofBudget).isInstanceOf(IllegalArgumentException.class);
                var tail = new StageObjectRetention.Window(largeSize - 4, 4);
                var signedTail = retainedWindow(descriptor, large, tail);
                String tailJson = encode(signedTail);
                var tailGrant = new FileAccessGrant(workerBase, tailJson, FileAccessSignature.sign(SECRET, tailJson),
                        signedTail.operation(), KEY, signedTail.expiresAtEpochMillis());
                // Simulate an already proved exact large version; the read command must not fetch the full object.
                assertThat(client.readRetentionWindow(tailGrant, large, tail).bytes())
                        .containsExactly((byte) 4, (byte) 3, (byte) 2, (byte) 1);
                assertThat(requests).containsExactly("HEAD /fixture-bucket/stage/media.bin?versionId=" + VERSION,
                        "GET /fixture-bucket/stage/media.bin?versionId=" + VERSION);
            } finally {
                endpointServer.stop();
            }
        } finally {
            store.stop(0);
        }
    }

    private record SlowProofResponse(String phase, CountDownLatch afterTimeout) {
        private void stall() throws IOException {
            try {
                if (!afterTimeout.await(12, TimeUnit.SECONDS)) throw new IOException("Slow test response was not released");
            } catch (InterruptedException cancelled) {
                Thread.currentThread().interrupt();
                throw new IOException("Slow test response interrupted", cancelled);
            }
        }
    }

    @Test
    @Timeout(18)
    void signedDeadlineBoundsHeadGetOpenAndBodyAndReleasesTheOnlyReadSlot() throws Exception {
        var requests = java.util.Collections.synchronizedList(new ArrayList<String>());
        var slow = new AtomicReference<SlowProofResponse>();
        var store = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var httpThreads = Executors.newCachedThreadPool();
        store.setExecutor(httpThreads);
        store.createContext("/", exchange -> {
            try (exchange) {
                String method = exchange.getRequestMethod();
                requests.add(method + " " + exchange.getRequestURI().getRawQuery());
                if (!"123456789012".equals(exchange.getRequestHeaders().getFirst("x-amz-expected-bucket-owner"))) {
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                var current = slow.get();
                if (current != null && current.phase().equals(method)) current.stall();
                var headers = exchange.getResponseHeaders();
                headers.set("Last-Modified", "Wed, 01 Jan 2020 00:00:00 GMT");
                headers.set("ETag", "\"original\"");
                headers.set("x-amz-version-id", VERSION);
                headers.set("Content-Length", Integer.toString(PAYLOAD.length));
                if (method.equals("HEAD")) {
                    headers.set("x-amz-object-lock-mode", "COMPLIANCE");
                    headers.set("x-amz-object-lock-retain-until-date", RETAINED.toString());
                    exchange.sendResponseHeaders(200, -1);
                } else {
                    headers.set("Content-Range", "bytes 0-" + (PAYLOAD.length - 1) + "/" + PAYLOAD.length);
                    exchange.sendResponseHeaders(206, PAYLOAD.length);
                    if (current != null && current.phase().equals("BODY")) {
                        exchange.getResponseBody().write(PAYLOAD, 0, 1);
                        exchange.getResponseBody().flush();
                        current.stall();
                        exchange.getResponseBody().write(PAYLOAD, 1, PAYLOAD.length - 1);
                    } else {
                        exchange.getResponseBody().write(PAYLOAD);
                    }
                }
            }
        });
        store.start();
        String endpoint = "http://127.0.0.1:" + store.getAddress().getPort();
        var alarms = Executors.newSingleThreadScheduledExecutor();
        try (var worker = new FileSpaceFileResource(new ObjectStoreAccessorFactory(List.of(
                new S3ObjectStoreAccessorProvider(AnonymousCredentialsProvider.create()))), SECRET,
                JsonMapperFactory.create(), System::currentTimeMillis, event -> {}, new FileReadWatchdog(alarms, 1))) {
            String hash = Sha256Digests.sha256Hex(PAYLOAD);
            var normal = grant(endpoint, hash);
            assertThat(worker.retentionProof(normal).retainedUntilEpochMillis()).isEqualTo(RETAINED.toEpochMilli());
            for (String phase : List.of("HEAD", "GET", "BODY")) {
                requests.clear();
                var delayed = new SlowProofResponse(phase, new CountDownLatch(1));
                slow.set(delayed);
                try {
                    var grant = grant(endpoint, hash, System.currentTimeMillis() + 1_500);
                    long started = System.nanoTime();
                    assertThatThrownBy(() -> worker.retentionProof(grant))
                            .isInstanceOfAny(PangrovaException.class, IOException.class);
                    assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)).isLessThan(5_000);
                    if (phase.equals("HEAD")) {
                        assertThat(requests).containsExactly("HEAD versionId=" + VERSION);
                    } else {
                        assertThat(requests).containsExactly(
                                "HEAD versionId=" + VERSION, "GET versionId=" + VERSION);
                    }
                } finally {
                    slow.set(null);
                    delayed.afterTimeout().countDown();
                }
                assertThat(worker.retentionProof(normal).retainedUntilEpochMillis()).isEqualTo(RETAINED.toEpochMilli());
            }
        } finally {
            store.stop(0);
            httpThreads.shutdownNow();
        }
    }

    private static FileAccessDescriptor grant(String endpoint, String sha256) {
        return grant(endpoint, sha256, Long.MAX_VALUE);
    }

    private static FileAccessDescriptor grant(String endpoint, String sha256, long expiresAt) {
        var ordinary = new FileAccessDescriptor("stage-s3", StorageType.S3, "fixture-bucket", "", endpoint,
                "us-east-1", true, "stage", KEY, "head", expiresAt, UUID.randomUUID().toString(),
                "publisher", "sample-tenant", UUID.randomUUID().toString(), 1);
        var options = java.util.Map.of("path-style-access", "true", "expected-bucket-owner", "123456789012");
        var profile = new org.pangrova.filesystem.api.profile.StorageProfile(ordinary.profileName(), ordinary.type(),
                ordinary.bucket(), ordinary.prefix(), ordinary.endpoint(), ordinary.region(), java.util.Map.of(), options);
        var location = new ObjectLocation(profile, ordinary.baseKey());
        var challenge = new StageObjectRetention.Challenge(location.exactRevision(KEY, VERSION, PAYLOAD.length),
                sha256, HORIZON.toEpochMilli());
        return new FileAccessDescriptor(ordinary.profileName(), ordinary.type(), ordinary.bucket(), ordinary.prefix(),
                ordinary.endpoint(), ordinary.region(), ordinary.pathStyleAccess(), ordinary.baseKey(), ordinary.path(),
                "retention_proof", ordinary.expiresAtEpochMillis(), ordinary.spaceId(), ordinary.subject(),
                ordinary.tenantId(), ordinary.profileIncarnationId(), ordinary.profileRevision(), null, challenge,
                StageObjectRetention.StorageFence.from(profile), null);
    }

    private static FileAccessDescriptor retainedWindow(FileAccessDescriptor original,
            StageObjectRetention.Window range) {
        return retainedWindow(original, original.retentionChallenge(), range);
    }

    private static FileAccessDescriptor retainedWindow(FileAccessDescriptor original,
            StageObjectRetention.Challenge challenge, StageObjectRetention.Window range) {
        return new FileAccessDescriptor(original.profileName(), original.type(), original.bucket(), original.prefix(),
                original.endpoint(), original.region(), original.pathStyleAccess(), original.baseKey(), original.path(),
                "retention_window", original.expiresAtEpochMillis(), original.spaceId(), original.subject(),
                original.tenantId(), original.profileIncarnationId(), original.profileRevision(), original.route(),
                challenge, original.retentionStorageFence(), range);
    }

    private static String encode(FileAccessDescriptor request) throws IOException {
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString(JsonMapperFactory.create().writeValueAsBytes(request));
    }
}

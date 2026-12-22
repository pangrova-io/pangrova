package org.pangrova.shuffle.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.VersionedObjectNamespace;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider;
import org.pangrova.shuffle.server.enums.PutResult;
import org.pangrova.shuffle.server.exception.RejectedPutException;
import org.pangrova.shuffle.server.exception.ShuffleServiceException;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Wire-level evidence for the qualified adapter, without substituting an in-memory filesystem. */
class FilesystemShuffleStorageHttpTest {
    private static final String V1 = "opaque-version-one";
    private static final String ROOT = "warehouse/run/";
    private static final UUID RESERVATION = UUID.fromString("8472769f-ef5f-45b1-9c2a-a796c6263036");
    private static final byte[] CONTENT = "range-page".getBytes(StandardCharsets.UTF_8);
    private static final byte[] DIGEST = Sha256Digests.sha256().digest(CONTENT);
    private static final String CHECKSUM = Base64.getEncoder().encodeToString(DIGEST);

    @Test
    void conditionalWriteProofStreamingReadAndFencedPagesRemainProviderChecked() throws Exception {
        var requests = new AtomicInteger();
        var uncertain = new AtomicInteger();
        var deletes = new AtomicInteger();
        var wireFailure = new AtomicReference<Throwable>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                requests.incrementAndGet();
                serve(exchange, uncertain, deletes);
            } catch (Throwable failure) {
                wireFailure.compareAndSet(null, failure);
            }
        });
        server.start();
        var profile = new StorageProfile("shuffle", StorageType.S3, "bucket", "warehouse",
                "http://127.0.0.1:" + server.getAddress().getPort(), "us-east-1", Map.of(),
                Map.of("path-style-access", "true"));
        var location = new ObjectLocation(profile, "warehouse");
        var clocks = new VersionedObjectNamespace.Timeouts(Duration.ofSeconds(4), Duration.ofSeconds(2));
        try (var owner = new S3ObjectStoreAccessorProvider(StaticCredentialsProvider.create(
                AwsBasicCredentials.create("local", "test-only")));
                var namespace = owner.openVersionedNamespace(location, clocks)) {
            var storage = new FilesystemShuffleStorage(namespace, () -> {});
            assertThat(storage.putManifestNode("run/node", CONTENT, DIGEST, RESERVATION)).isEqualTo(PutResult.CONFIRMED);
            assertThat(storage.putImmutable("run/conflict", () -> new ByteArrayInputStream(CONTENT),
                    CONTENT.length, DIGEST)).isEqualTo(PutResult.CONDITIONAL_WRITE_REJECTED);
            assertThatThrownBy(() -> storage.putManifestNode("run/absent", CONTENT, DIGEST, RESERVATION))
                    .isInstanceOf(RejectedPutException.class);
            assertThatThrownBy(() -> storage.putManifestNode("run/unknown", CONTENT, DIGEST, RESERVATION))
                    .isNotInstanceOf(RejectedPutException.class);
            assertThat(uncertain).hasValue(1);
            storage.verifyStored("run/node", CONTENT.length, DIGEST);
            assertThat(storage.get("run/node", CONTENT.length)).containsExactly(CONTENT);
            assertThatThrownBy(() -> storage.get("run/node", CONTENT.length + 1))
                    .isInstanceOf(ShuffleServiceException.class);
            var page = storage.listVersions("run/", 10);
            assertThat(page.versions()).hasSize(3);
            assertThat(page.versions().get(1).versionId()).isEqualTo("null");
            assertThat(page.versions().get(2).deleteMarker()).isTrue();
            var version = page.versions().get(0);
            assertThat(storage.manifestWriteReceipt(version)).contains(
                    new ShuffleObjectStorage.ManifestWriteReceipt("run/node", RESERVATION));
            int before = requests.get();
            var foreign = new VersionedObjectNamespace.Version("b".repeat(64), "run/node", V1, false);
            assertThatThrownBy(() -> storage.manifestWriteReceipt(foreign))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> storage.deleteVersions("run/", List.of(foreign)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> storage.deleteVersions("run/", List.of(new VersionedObjectNamespace.Version(
                    version.scopeSha256(), "run-neighbor/node", V1, false)))).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> storage.deleteVersions("", page.versions())).isInstanceOf(IllegalArgumentException.class);
            assertThat(requests).hasValue(before);
            assertThatThrownBy(() -> storage.deleteVersions("run/", page.versions()))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("AccessDenied");
            storage.deleteVersions("run/", page.versions());
            assertThat(deletes).hasValue(2);
            assertThat(wireFailure.get()).isNull();
        } finally {
            server.stop(0);
        }
    }

    private static void serve(HttpExchange request, AtomicInteger uncertain, AtomicInteger deletes) throws Exception {
        String key = request.getRequestURI().getPath();
        assertThat(key).matches("/bucket(?:/warehouse/run/[^/]+|/?)");
        String query = request.getRequestURI().getRawQuery();
        var headers = request.getResponseHeaders();
        if ("PUT".equals(request.getRequestMethod())) {
            // Consume the entire request even when replying 4xx/5xx, as a real endpoint does.
            request.getRequestBody().transferTo(java.io.OutputStream.nullOutputStream());
            assertThat(request.getRequestHeaders().getFirst("If-None-Match")).isEqualTo("*");
            assertThat(request.getRequestHeaders().getFirst("x-amz-checksum-sha256")).isEqualTo(CHECKSUM);
            if (key.endsWith("/conflict")) {
                error(request, 412, "PreconditionFailed");
            } else if (key.endsWith("/absent")) {
                error(request, 404, "NoSuchBucket");
            } else if (key.endsWith("/unknown")) {
                uncertain.incrementAndGet();
                error(request, 503, "ServiceUnavailable");
            } else {
                assertThat(request.getRequestHeaders().getFirst("x-amz-meta-pangrova-manifest-reservation"))
                        .isEqualTo(RESERVATION.toString());
                headers.set("x-amz-version-id", V1);
                request.sendResponseHeaders(200, -1);
            }
        } else if ("HEAD".equals(request.getRequestMethod())) {
            headers.set("Content-Length", Integer.toString(CONTENT.length));
            if (query == null) {
                assertThat(request.getRequestHeaders().getFirst("x-amz-checksum-mode")).isEqualTo("ENABLED");
                headers.set("x-amz-checksum-sha256", CHECKSUM);
            } else {
                assertThat(query).isEqualTo("versionId=" + V1);
                headers.set("x-amz-version-id", V1);
                headers.set("x-amz-meta-pangrova-manifest-reservation", RESERVATION.toString());
            }
            request.sendResponseHeaders(200, -1);
        } else if (query != null && query.contains("versions")) {
            assertThat(java.net.URLDecoder.decode(query, StandardCharsets.UTF_8)).contains("prefix=" + ROOT);
            body(request, 200, ("<ListVersionsResult><IsTruncated>false</IsTruncated><Version><Key>" + ROOT
                    + "node</Key><VersionId>" + V1 + "</VersionId></Version><Version><Key>" + ROOT
                    + "suspended</Key><VersionId>null</VersionId></Version><DeleteMarker><Key>" + ROOT
                    + "old</Key><VersionId>marker-2</VersionId></DeleteMarker></ListVersionsResult>")
                    .getBytes(StandardCharsets.UTF_8));
        } else if ("POST".equals(request.getRequestMethod())) {
            assertThat(query).contains("delete");
            byte[] payload = request.getRequestBody().readAllBytes();
            byte[] transportChecksum = java.security.MessageDigest.getInstance("MD5").digest(payload);
            assertThat(request.getRequestHeaders().getFirst("Content-MD5"))
                    .isEqualTo(Base64.getEncoder().encodeToString(transportChecksum));
            String xml = new String(payload, StandardCharsets.UTF_8);
            assertThat(xml).contains(ROOT + "node", V1, ROOT + "old", "marker-2", "<VersionId>null</VersionId>");
            String result = deletes.incrementAndGet() == 1
                    ? "<DeleteResult><Error><Key>warehouse/run/node</Key><VersionId>" + V1
                            + "</VersionId><Code>AccessDenied</Code></Error></DeleteResult>"
                    : "<DeleteResult/>";
            body(request, 200, result.getBytes(StandardCharsets.UTF_8));
        } else {
            body(request, 200, CONTENT);
        }
    }

    private static void error(HttpExchange request, int status, String code) throws IOException {
        body(request, status, ("<Error><Code>" + code + "</Code></Error>").getBytes(StandardCharsets.UTF_8));
    }

    private static void body(HttpExchange request, int status, byte[] bytes) throws IOException {
        request.sendResponseHeaders(status, bytes.length);
        request.getResponseBody().write(bytes);
    }
}

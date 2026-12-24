package org.pangrova.worker.file;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ProxySelector;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.file.api.access.FileAccessGrant;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.space.FileSpaceLayout;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.local.object.LocalObjectStoreAccessorProvider;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.security.api.audit.AuditEvent;
import org.pangrova.security.api.enums.AuditEventType;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;
import org.pangrova.worker.http.endpoint.InternalAuthFilter;
import org.pangrova.worker.http.endpoint.WorkerExceptionMapper;

import static org.assertj.core.api.Assertions.assertThat;

/** Coordinator-issued grants and real Worker HTTP over LOCAL disk or the pinned OSS SDK and TLS fixture. */
class FileSpaceMultipartProviderHttpTest {
    private static final int BUFFER_BYTES = 64 * 1024;
    private static final long PART_BYTES = 8L * 1024 * 1024;
    private static final long TAIL_BYTES = 137;
    private static final String VERSION = "ordinary-oss-version";
    private static final String TAG = "\"ordinary-multipart-tag\"";
    private static final String BUCKET = "test-bucket";
    private static final String KEY = "files/data.bin";
    private static final String ROUTE = "/test-bucket/files/data.bin";
    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .proxy(ProxySelector.of(null)).connectTimeout(Duration.ofSeconds(10)).build();
    private final ObjectMapper mapper = JsonMapperFactory.create();

    @TempDir Path directory;

    @Test
    void twoWorkerHttpEndpointsCompleteReadAndAbortOrdinaryOssMultipart() throws Exception {
        var firstInput = directory.resolve("first-source");
        var tailInput = directory.resolve("tail-source");
        var expected = Sha256Digests.sha256();
        writePattern(firstInput, PART_BYTES, (byte) 23, expected);
        writePattern(tailInput, TAIL_BYTES, (byte) 43, expected);
        String checksum = HexFormat.of().formatHex(expected.digest());
        var audit = new CopyOnWriteArrayList<AuditEvent>();
        var now = new AtomicLong(FileSpaceStorageRouteTest.NOW);
        try (var oss = new OssMultipartBackend(directory);
                var first = new WorkerEndpoint(oss, audit, now);
                var second = new WorkerEndpoint(oss, audit, now)) {
            var uploadGrant = FileSpaceStorageRouteTest.issue(oss.profile(), FileSpaceType.STAGE, "write");
            var session = begin(first.url(), uploadGrant);
            var firstPart = part(first.url(), uploadGrant, session.uploadId(), 1, firstInput);
            now.addAndGet(Duration.ofMinutes(1).toMillis());
            var renewed = FileSpaceStorageRouteTest.issue(oss.profile(), FileSpaceType.STAGE, "write", now.get());
            assertThat(renewed.descriptor()).isNotEqualTo(uploadGrant.descriptor());
            var finalPart = part(second.url(), renewed, session.uploadId(), 2, tailInput);
            var completed = complete(second.url(), renewed, session.uploadId(), List.of(finalPart, firstPart));
            assertThat(completed.immutableVersionId()).isEqualTo(VERSION);
            assertThat(completed.size()).isEqualTo(PART_BYTES + TAIL_BYTES);
            assertThat(completed.path()).isEqualTo("data.bin");
            assertThat(oss.initiations).hasValue(1);
            assertThat(oss.partWrites).hasValue(2);
            assertThat(oss.completions).hasValue(1);
            assertThat(oss.heads).hasValue(1); // The completion response's original version, not latest.
            assertThat(oss.lastHeadVersion).isEqualTo(VERSION);
            assertThat(oss.sessions).isEmpty();

            var read = FileSpaceStorageRouteTest.issue(oss.profile(), FileSpaceType.STAGE, "read", now.get());
            var head = send(HttpRequest.newBuilder(URI.create(first.url() + "/head" + query(
                    FileSpaceStorageRouteTest.issue(oss.profile(), FileSpaceType.STAGE, "head", now.get()))))
                    .POST(HttpRequest.BodyPublishers.noBody()));
            assertThat(head.statusCode()).as(head.body()).isEqualTo(200);
            assertThat(mapper.readValue(head.body(), FileStat.class)).isEqualTo(completed);
            verifyDownload(second.url(), read, VERSION, checksum, directory.resolve("first-download"));
            assertThat(oss.lastGetVersion).isEqualTo(VERSION);
            verifyPartBoundary(first.url(), read, VERSION);

            // A second ordinary upload is aborted through a different HTTP Worker.
            // Its incomplete parts cannot replace the previous completed content.
            var incomplete = begin(first.url(), renewed);
            part(second.url(), renewed, incomplete.uploadId(), 1, tailInput);
            var aborted = send(HttpRequest.newBuilder(URI.create(first.url() + "/multipart" + query(renewed)
                    + "&uploadId=" + incomplete.uploadId())).DELETE());
            assertThat(aborted.statusCode()).isEqualTo(204);
            assertThat(oss.aborts).hasValue(1);
            assertThat(oss.absenceProbes).hasValue(1);
            assertThat(oss.sessions).isEmpty();
            verifyDownload(first.url(), read, VERSION, checksum, directory.resolve("after-abort-download"));
        }
        assertThat(audit.stream().filter(event -> event.eventType() == AuditEventType.FILE_UPLOADED)).hasSize(1);
        assertThat(audit.stream().filter(event -> event.eventType() == AuditEventType.FILE_DOWNLOADED)).hasSize(3);
    }

    @Test
    void multipartIngressRejectsExcessBeforeProviderAndReleasesAfterTheEnteredWritesJoin() throws Exception {
        var audit = new CopyOnWriteArrayList<AuditEvent>();
        var now = new AtomicLong(FileSpaceStorageRouteTest.NOW);
        try (var oss = new OssMultipartBackend(directory); var worker = new WorkerEndpoint(oss, audit, now)) {
            var grant = FileSpaceStorageRouteTest.issue(oss.profile(), FileSpaceType.STAGE, "write", now.get());
            var session = begin(worker.url(), grant);
            int max = FileMultipartIngress.MAX_TENANT_PARTS;
            var rejectedSize = CLIENT.send(partRequest(worker.url(), grant, session.uploadId(), 1,
                    FileSpaceFileResource.MULTIPART_PART_SIZE + 1, HttpRequest.BodyPublishers.noBody()),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(rejectedSize.statusCode()).isEqualTo(400); // Exact size and HTTP framing disagree.
            var validFraming = HttpRequest.BodyPublishers.ofInputStream(
                    () -> new java.io.ByteArrayInputStream(new byte[0]));
            var cap = CLIENT.send(partRequest(worker.url(), grant, session.uploadId(), 1,
                    FileSpaceFileResource.MULTIPART_PART_SIZE + 1, validFraming),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(cap.statusCode()).isEqualTo(413);
            assertThat(oss.partWrites).hasValue(0);

            var barrier = new ProviderPause(max);
            oss.partPause = barrier;
            var waiting = new java.util.ArrayList<CompletableFuture<HttpResponse<String>>>();
            for (int number = 1; number <= max; number++) {
                waiting.add(CLIENT.sendAsync(partRequest(worker.url(), grant, session.uploadId(), number,
                        1, HttpRequest.BodyPublishers.ofByteArray(new byte[]{(byte) number})),
                        HttpResponse.BodyHandlers.ofString()));
            }
            try {
                assertThat(barrier.entered.await(10, TimeUnit.SECONDS)).isTrue();
                assertThat(oss.partWrites).hasValue(max);
                var refused = CLIENT.send(partRequest(worker.url(), grant, session.uploadId(), max + 1,
                        1, HttpRequest.BodyPublishers.ofByteArray(new byte[]{9})),
                        HttpResponse.BodyHandlers.ofString());
                assertThat(refused.statusCode()).isEqualTo(429);
                var detail = mapper.readTree(refused.body());
                assertThat(detail.path("error_code").textValue()).isEqualTo("FILE-0008");
                assertThat(detail.path("error_type").textValue()).isEqualTo("USER_ERROR");
                assertThat(oss.partWrites).hasValue(max);
            } finally {
                barrier.release.countDown();
            }
            for (var receipt : waiting) {
                assertThat(receipt.get(10, TimeUnit.SECONDS).statusCode()).isEqualTo(200);
            }
            assertThat(CLIENT.send(partRequest(worker.url(), grant, session.uploadId(), max + 1,
                    1, HttpRequest.BodyPublishers.ofByteArray(new byte[]{9})),
                    HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(200);
            assertThat(oss.partWrites).hasValue(max + 1);
            assertThat(send(HttpRequest.newBuilder(URI.create(worker.url() + "/multipart" + query(grant)
                    + "&uploadId=" + session.uploadId())).DELETE()).statusCode()).isEqualTo(204);
            assertThat(oss.sessions).isEmpty();

            var maximum = directory.resolve("maximum-part.bin");
            try (var input = new java.io.RandomAccessFile(maximum.toFile(), "rw")) {
                input.setLength(FileSpaceFileResource.MULTIPART_PART_SIZE);
            }
            var atLimit = begin(worker.url(), grant);
            assertThat(part(worker.url(), grant, atLimit.uploadId(), 1, maximum).size())
                    .isEqualTo(FileSpaceFileResource.MULTIPART_PART_SIZE);
            assertThat(send(HttpRequest.newBuilder(URI.create(worker.url() + "/multipart" + query(grant)
                    + "&uploadId=" + atLimit.uploadId())).DELETE()).statusCode()).isEqualTo(204);
            assertThat(oss.sessions).isEmpty();
        }
    }

    @Test
    void multipartChunkedTrailingBytesNeverProduceAnAcknowledgedProviderPart() throws Exception {
        var audit = new CopyOnWriteArrayList<AuditEvent>();
        var now = new AtomicLong(FileSpaceStorageRouteTest.NOW);
        try (var oss = new OssMultipartBackend(directory); var worker = new WorkerEndpoint(oss, audit, now)) {
            var grant = FileSpaceStorageRouteTest.issue(oss.profile(), FileSpaceType.STAGE, "write", now.get());
            var session = begin(worker.url(), grant);
            var conflict = CLIENT.send(partRequest(worker.url(), grant, session.uploadId(), 1, 2,
                    HttpRequest.BodyPublishers.ofByteArray(new byte[]{1, 2, 3})),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(conflict.statusCode()).isEqualTo(400);
            assertThat(oss.partWrites).hasValue(0);
            var chunked = CLIENT.send(partRequest(worker.url(), grant, session.uploadId(), 1, 2,
                    HttpRequest.BodyPublishers.ofInputStream(
                            () -> new java.io.ByteArrayInputStream(new byte[]{1, 2, 3}))),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(chunked.statusCode()).isGreaterThanOrEqualTo(400);
            assertThat(oss.partWrites).hasValue(0);
            assertThat(oss.sessions.values()).allSatisfy(parts -> assertThat(parts).isEmpty());
            assertThat(oss.completions).hasValue(0);
            assertThat(audit).isEmpty();
            // Explicit abort of the original incomplete session; no blind retry
            // or promotion of a provider error to a successful receipt.
            assertThat(send(HttpRequest.newBuilder(URI.create(worker.url() + "/multipart" + query(grant)
                    + "&uploadId=" + session.uploadId())).DELETE()).statusCode()).isEqualTo(204);
            assertThat(oss.sessions).isEmpty();

            // Valid chunked framing remains the same original provider path.
            var valid = begin(worker.url(), grant);
            var accepted = CLIENT.send(partRequest(worker.url(), grant, valid.uploadId(), 1, 2,
                    HttpRequest.BodyPublishers.ofInputStream(
                            () -> new java.io.ByteArrayInputStream(new byte[]{7, 8}))),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(accepted.statusCode()).isEqualTo(200);
            assertThat(mapper.readValue(accepted.body(), UploadedPart.class).size()).isEqualTo(2);
            assertThat(oss.partWrites).hasValue(1);
            assertThat(oss.sessions.values()).singleElement().satisfies(parts -> {
                assertThat(parts.keySet()).containsExactly(1);
                assertThat(parts.get(1)).hasBinaryContent(new byte[]{7, 8});
            });
            assertThat(send(HttpRequest.newBuilder(URI.create(worker.url() + "/multipart" + query(grant)
                    + "&uploadId=" + valid.uploadId())).DELETE()).statusCode()).isEqualTo(204);
            assertThat(oss.sessions).isEmpty();
        }
    }

    private static HttpRequest partRequest(String base, FileAccessGrant grant, String session, int part,
            long length, HttpRequest.BodyPublisher body) {
        return HttpRequest.newBuilder(URI.create(base + "/multipart/part" + query(grant)
                + "&uploadId=" + session + "&partNumber=" + part + "&length=" + length))
                .header("Content-Type", "application/octet-stream").PUT(body).build();
    }

    @Test
    void localMultipartResumesAfterOpeningWorkerStopsAndPublishesOrderedReceipt() throws Exception {
        var root = Files.createDirectories(directory.resolve("local-objects"));
        String location = FileSpaceLayout.normalizeLocation(Files.createDirectories(root.resolve("files"))
                .toUri().toString());
        var profile = new StorageProfile("local", StorageType.LOCAL, root.toString(), "files", "", "",
                Map.of(), Map.of());
        var firstInput = directory.resolve("local-first-source");
        var tailInput = directory.resolve("local-tail-source");
        var expected = Sha256Digests.sha256();
        writePattern(firstInput, PART_BYTES, (byte) 23, expected);
        writePattern(tailInput, TAIL_BYTES, (byte) 43, expected);
        String checksum = HexFormat.of().formatHex(expected.digest());
        var audit = new CopyOnWriteArrayList<AuditEvent>();
        var now = new AtomicLong(FileSpaceStorageRouteTest.NOW);

        FileSpaceFileResource.MultipartSession session;
        UploadedPart firstPart;
        try (var opening = new WorkerEndpoint(new LocalObjectStoreAccessorProvider(), audit, now,
                FileMultipartSessions.DEFAULT_INTERVAL)) {
            var grant = FileSpaceStorageRouteTest.issue(profile, FileSpaceType.STAGE, "write", now.get(), location);
            session = begin(opening.url(), grant);
            firstPart = part(opening.url(), grant, session.uploadId(), 1, firstInput);
        }
        // The independent Worker starts without the old upload map or accessor instance,
        // but shares the original durable local staging namespace.
        now.addAndGet(Duration.ofMinutes(1).toMillis());
        try (var resumed = new WorkerEndpoint(new LocalObjectStoreAccessorProvider(), audit, now,
                FileMultipartSessions.DEFAULT_INTERVAL)) {
            var grant = FileSpaceStorageRouteTest.issue(profile, FileSpaceType.STAGE, "write", now.get(), location);
            var finalPart = part(resumed.url(), grant, session.uploadId(), 2, tailInput);
            var completed = complete(resumed.url(), grant, session.uploadId(), List.of(finalPart, firstPart));
            assertThat(completed.path()).isEqualTo("data.bin");
            assertThat(completed.size()).isEqualTo(PART_BYTES + TAIL_BYTES);
            assertThat(completed.providerVersion()).isEqualTo(checksum);
            assertThat(Files.size(root.resolve("files/data.bin"))).isEqualTo(completed.size());
            try (var staged = Files.list(root.resolve(".pangrova-multipart"))) {
                assertThat(staged.filter(Files::isDirectory).toList()).isEmpty();
            }
            var read = FileSpaceStorageRouteTest.issue(profile, FileSpaceType.STAGE, "read", now.get(), location);
            verifyDownload(resumed.url(), read, completed.providerVersion(), checksum,
                    directory.resolve("local-download"));
            verifyPartBoundary(resumed.url(), read, completed.providerVersion());
        }
        assertThat(audit.stream().filter(event -> event.eventType() == AuditEventType.FILE_UPLOADED)).hasSize(1);
        assertThat(audit.stream().filter(event -> event.eventType() == AuditEventType.FILE_DOWNLOADED)).hasSize(2);
    }

    @Test
    void orderlyEndpointRetirementJoinsOriginalOssCompletionReceiptBeforeProviderClose() throws Exception {
        var firstInput = directory.resolve("closing-first-source");
        var tailInput = directory.resolve("closing-tail-source");
        var expected = Sha256Digests.sha256();
        writePattern(firstInput, PART_BYTES, (byte) 23, expected);
        writePattern(tailInput, TAIL_BYTES, (byte) 43, expected);
        String checksum = HexFormat.of().formatHex(expected.digest());
        var audit = new CopyOnWriteArrayList<AuditEvent>();
        var now = new AtomicLong(FileSpaceStorageRouteTest.NOW);
        try (var oss = new OssMultipartBackend(directory);
                var worker = new WorkerEndpoint(oss, audit, now)) {
            var grant = FileSpaceStorageRouteTest.issue(oss.profile(), FileSpaceType.STAGE, "write", now.get());
            var session = begin(worker.url(), grant);
            var first = part(worker.url(), grant, session.uploadId(), 1, firstInput);
            var last = part(worker.url(), grant, session.uploadId(), 2, tailInput);
            var barrier = new ProviderPause();
            oss.completePause = barrier;
            var completion = CompletableFuture.supplyAsync(() -> {
                try {
                    return complete(worker.url(), grant, session.uploadId(), List.of(first, last));
                } catch (Exception failure) {
                    throw new java.util.concurrent.CompletionException(failure);
                }
            });
            try {
                assertThat(barrier.entered.await(10, TimeUnit.SECONDS)).isTrue();
                // Close the resource, not its listening socket, while the already admitted
                // official SDK completion call is awaiting the original provider receipt.
                var closing = CompletableFuture.runAsync(worker.resource::close);
                try {
                    assertThatThrownByTimeout(closing);
                    assertThat(oss.completions).hasValue(0);
                } finally {
                    barrier.release.countDown();
                }
                var receipt = completion.get(10, TimeUnit.SECONDS);
                assertThat(receipt.immutableVersionId()).isEqualTo(VERSION);
                assertThat(receipt.size()).isEqualTo(PART_BYTES + TAIL_BYTES);
                closing.get(10, TimeUnit.SECONDS);
            } finally {
                barrier.release.countDown();
            }
            assertThat(oss.completions).hasValue(1);
            assertThat(oss.heads).hasValue(1);
            assertThat(oss.lastHeadVersion).isEqualTo(VERSION);
            assertThat(oss.sessions).isEmpty();
            try (var independent = new WorkerEndpoint(oss, audit, now)) {
                var read = FileSpaceStorageRouteTest.issue(oss.profile(), FileSpaceType.STAGE, "read", now.get());
                verifyDownload(independent.url(), read, VERSION, checksum, directory.resolve("closing-download"));
            }
        }
        assertThat(audit.stream().filter(event -> event.eventType() == AuditEventType.FILE_UPLOADED)).hasSize(1);
        assertThat(audit.stream().filter(event -> event.eventType() == AuditEventType.FILE_DOWNLOADED)).hasSize(1);
    }

    @Test
    void idleOssSessionExpiresWithoutANewUploadAndShutdownJoinsItsExactProviderCleanup() throws Exception {
        var now = new AtomicLong(FileSpaceStorageRouteTest.NOW);
        var part = Files.write(directory.resolve("idle-part"), new byte[]{1, 2, 3});
        var audit = new CopyOnWriteArrayList<AuditEvent>();
        try (var oss = new OssMultipartBackend(directory);
                var worker = new WorkerEndpoint(oss, audit, now, Duration.ofMillis(20))) {
            var grant = FileSpaceStorageRouteTest.issue(oss.profile(), FileSpaceType.STAGE, "write", now.get());
            var expired = begin(worker.url(), grant);
            part(worker.url(), grant, expired.uploadId(), 1, part);
            now.incrementAndGet();
            var laterGrant = FileSpaceStorageRouteTest.issue(oss.profile(), FileSpaceType.STAGE, "write", now.get());
            var fresh = begin(worker.url(), laterGrant);
            part(worker.url(), laterGrant, fresh.uploadId(), 1, part);
            assertThat(oss.sessions).hasSize(2);
            assertThat(oss.aborts).hasValue(0);
            var barrier = new ProviderPause();
            oss.abortPause = barrier;
            now.set(expired.expiresAtEpochMillis());
            assertThat(barrier.entered.await(10, TimeUnit.SECONDS)).isTrue();

            // Shutdown must join the entered exact abort and its ListParts proof before
            // releasing the official provider; it must not abort the fresh upload.
            var closing = CompletableFuture.runAsync(() -> {
                try {
                    worker.close();
                } catch (Exception failure) {
                    throw new java.util.concurrent.CompletionException(failure);
                }
            });
            try {
                assertThatThrownByTimeout(closing);
            } finally {
                barrier.release.countDown();
            }
            closing.get(10, TimeUnit.SECONDS);
            assertThat(oss.aborts).hasValue(1);
            assertThat(oss.absenceProbes).hasValue(1);
            assertThat(oss.sessions).hasSize(1);
            assertThat(oss.initiations).hasValue(2);
            assertThat(oss.completions).hasValue(0);
            assertThat(audit).isEmpty();
        }
    }

    private static void assertThatThrownByTimeout(CompletableFuture<Void> closing) {
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> closing.get(150, TimeUnit.MILLISECONDS))
                .isInstanceOf(java.util.concurrent.TimeoutException.class);
    }

    private static final class ProviderPause {
        final CountDownLatch entered;
        final CountDownLatch release = new CountDownLatch(1);

        ProviderPause() {
            this(1);
        }

        ProviderPause(int expectedCalls) {
            entered = new CountDownLatch(expectedCalls);
        }

        void waitForRelease() throws IOException {
            entered.countDown();
            try {
                if (!release.await(10, TimeUnit.SECONDS)) throw new IOException("Ordinary provider fixture timed out");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("Ordinary provider fixture interrupted", interrupted);
            }
        }
    }

    private FileSpaceFileResource.MultipartSession begin(String base, FileAccessGrant grant) throws Exception {
        var response = send(json(base + "/multipart/begin", new FileSpaceFileResource.BeginMultipartRequest(
                grant.descriptor(), grant.signature(), "application/octet-stream")));
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return mapper.readValue(response.body(), FileSpaceFileResource.MultipartSession.class);
    }

    private UploadedPart part(String base, FileAccessGrant grant, String upload, int number, Path file)
            throws Exception {
        var response = send(HttpRequest.newBuilder(URI.create(base + "/multipart/part" + query(grant)
                + "&uploadId=" + upload + "&partNumber=" + number))
                .header("Content-Type", "application/octet-stream").PUT(HttpRequest.BodyPublishers.ofFile(file)));
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        var result = mapper.readValue(response.body(), UploadedPart.class);
        assertThat(result.size()).isEqualTo(Files.size(file));
        return result;
    }

    private FileStat complete(String base, FileAccessGrant grant, String upload, List<UploadedPart> parts)
            throws Exception {
        var request = new FileSpaceFileResource.CompleteMultipartRequest(grant.descriptor(), grant.signature(),
                upload, parts.stream().map(part -> new FileSpaceFileResource.MultipartPart(part.partNumber(),
                        part.etag(), part.size())).toList());
        var response = send(json(base + "/multipart/complete", request));
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return mapper.readValue(response.body(), FileStat.class);
    }

    private void verifyDownload(String base, FileAccessGrant grant, String version, String expected, Path output)
            throws Exception {
        var request = HttpRequest.newBuilder(URI.create(base + "/object" + query(grant) + "&version=" + version))
                .timeout(Duration.ofSeconds(30)).GET().build();
        var response = CLIENT.send(request, HttpResponse.BodyHandlers.ofFile(output));
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValueAsLong("Content-Length")).hasValue(PART_BYTES + TAIL_BYTES);
        assertThat(Files.size(output)).isEqualTo(PART_BYTES + TAIL_BYTES);
        var digest = Sha256Digests.sha256();
        try (var stream = Files.newInputStream(output)) {
            byte[] buffer = new byte[BUFFER_BYTES];
            for (int count; (count = stream.read(buffer)) != -1;) digest.update(buffer, 0, count);
        }
        assertThat(HexFormat.of().formatHex(digest.digest())).isEqualTo(expected);
    }

    private static void verifyPartBoundary(String base, FileAccessGrant grant, String version) throws Exception {
        long start = PART_BYTES - 3;
        long end = PART_BYTES + 3;
        var request = HttpRequest.newBuilder(URI.create(base + "/object" + query(grant) + "&version=" + version))
                .header("Range", "bytes=" + start + "-" + end).timeout(Duration.ofSeconds(30)).GET().build();
        var response = CLIENT.send(request, HttpResponse.BodyHandlers.ofByteArray());
        assertThat(response.statusCode()).isEqualTo(206);
        assertThat(response.headers().firstValue("Content-Range"))
                .contains("bytes " + start + "-" + end + "/" + (PART_BYTES + TAIL_BYTES));
        assertThat(response.body()).containsExactly(23, 23, 23, 43, 43, 43, 43);
    }

    private static void writePattern(Path path, long remaining, byte value, MessageDigest digest) throws IOException {
        byte[] buffer = new byte[BUFFER_BYTES];
        Arrays.fill(buffer, value);
        try (var output = Files.newOutputStream(path)) {
            while (remaining > 0) {
                int count = (int) Math.min(remaining, buffer.length);
                output.write(buffer, 0, count);
                digest.update(buffer, 0, count);
                remaining -= count;
            }
        }
    }

    private HttpRequest.Builder json(String url, Object body) throws Exception {
        return HttpRequest.newBuilder(URI.create(url)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body)));
    }

    private static HttpResponse<String> send(HttpRequest.Builder request) throws Exception {
        return CLIENT.send(request.timeout(Duration.ofSeconds(30)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String query(FileAccessGrant grant) {
        return "?descriptor=" + grant.descriptor() + "&signature=" + grant.signature();
    }

    private static final class WorkerEndpoint implements AutoCloseable {
        private final FileSpaceFileResource resource;
        private final Server server;

        WorkerEndpoint(OssMultipartBackend oss, List<AuditEvent> audit, AtomicLong now) throws Exception {
            this(oss, audit, now, FileMultipartSessions.DEFAULT_INTERVAL);
        }

        WorkerEndpoint(OssMultipartBackend oss, List<AuditEvent> audit, AtomicLong now, Duration cleanupInterval)
                throws Exception {
            this(oss.provider(), audit, now, cleanupInterval);
        }

        WorkerEndpoint(ObjectStoreAccessorProvider provider, List<AuditEvent> audit, AtomicLong now,
                Duration cleanupInterval) throws Exception {
            var factory = new ObjectStoreAccessorFactory(List.of(provider));
            resource = new FileSpaceFileResource(factory, FileSpaceStorageRouteTest.SECRET,
                    JsonMapperFactory.create(), now::get, audit::add, new FileReadWatchdog(), cleanupInterval);
            var handler = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
            handler.setContextPath("/");
            var config = new ResourceConfig().register(resource)
                    .register(new InternalAuthFilter(FileSpaceStorageRouteTest.SECRET))
                    .register(WorkerExceptionMapper.class).register(JacksonFeature.class);
            handler.addServlet(new ServletHolder(new ServletContainer(config)), "/*");
            server = EmbeddedHttpServerFactory.create(new InetSocketAddress("127.0.0.1", 0), handler, 16);
            try {
                server.start();
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        String url() {
            return "http://127.0.0.1:" + EmbeddedHttpServerFactory.getPort(server) + "/v1/file-space";
        }

        @Override
        public void close() throws Exception {
            try {
                server.stop();
            } finally {
                resource.close();
            }
        }
    }

    /** Minimal positive OSS protocol fixture. Payloads and multipart parts are streamed through actual files. */
    private static final class OssMultipartBackend implements AutoCloseable {
        private final Path directory;
        private final Path published;
        private final TestTlsAuthority authority;
        private final HttpsServer server;
        private final java.util.concurrent.ExecutorService providerThreads =
                java.util.concurrent.Executors.newFixedThreadPool(FileMultipartIngress.MAX_TENANT_PARTS + 2);
        private final Map<String, Map<Integer, Path>> sessions = new ConcurrentHashMap<>();
        private final AtomicInteger initiations = new AtomicInteger();
        private final AtomicInteger partWrites = new AtomicInteger();
        private final AtomicInteger completions = new AtomicInteger();
        private final AtomicInteger heads = new AtomicInteger();
        private final AtomicInteger aborts = new AtomicInteger();
        private final AtomicInteger absenceProbes = new AtomicInteger();
        private volatile ProviderPause abortPause;
        private volatile ProviderPause partPause;
        private volatile ProviderPause completePause;
        private volatile String lastHeadVersion;
        private volatile String lastGetVersion;

        OssMultipartBackend(Path directory) throws Exception {
            this.directory = directory;
            published = directory.resolve("oss-published");
            authority = new TestTlsAuthority(directory);
            HttpsServer opened = null;
            try {
                var identity = authority.issue("oss", "localhost", false);
                opened = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
                opened.setHttpsConfigurator(new HttpsConfigurator(
                        TestHttpsEndpoint.serverContext(authority.root(), identity)));
                opened.createContext("/", this::serve);
                opened.setExecutor(providerThreads);
                opened.start();
                server = opened;
            } catch (Exception | Error failure) {
                if (opened != null) opened.stop(0);
                providerThreads.shutdownNow();
                try {
                    authority.close();
                } catch (IOException cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        StorageProfile profile() {
            return new StorageProfile("files", StorageType.OSS, BUCKET, "files",
                    "https://localhost:" + server.getAddress().getPort(), "cn-hangzhou",
                    Map.of(), Map.of("path-style-access", "true"));
        }

        OssObjectStoreAccessorProvider provider() throws Exception {
            return new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("test-id", "test-secret"),
                    TestHttpsEndpoint.trustContext(authority.root()));
        }

        private void serve(HttpExchange exchange) throws IOException {
            try (exchange) {
                String path = exchange.getRequestURI().getPath();
                String method = exchange.getRequestMethod();
                var query = parseQuery(exchange.getRequestURI().getRawQuery());
                if ((path.equals("/" + BUCKET) || path.equals("/" + BUCKET + "/"))
                        && query.containsKey("versioning")) {
                    xml(exchange, 200, "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>");
                } else if (!path.equals(ROUTE)) {
                    exchange.sendResponseHeaders(400, -1);
                } else if ("POST".equals(method) && query.containsKey("uploads")) {
                    initiate(exchange);
                } else if (query.containsKey("uploadId")) {
                    multipart(exchange, query);
                } else if ("HEAD".equals(method)) {
                    head(exchange, query.get("versionId"));
                } else if ("GET".equals(method)) {
                    get(exchange, query.get("versionId"));
                } else {
                    exchange.sendResponseHeaders(400, -1);
                }
            }
        }

        private void initiate(HttpExchange exchange) throws IOException {
            String id = UUID.randomUUID().toString();
            sessions.put(id, new ConcurrentHashMap<>());
            initiations.incrementAndGet();
            xml(exchange, 200, "<InitiateMultipartUploadResult><Bucket>" + BUCKET + "</Bucket><Key>" + KEY
                    + "</Key><UploadId>" + id + "</UploadId></InitiateMultipartUploadResult>");
        }

        private void multipart(HttpExchange exchange, Map<String, String> query) throws IOException {
            String id = query.get("uploadId");
            var parts = sessions.get(id);
            String method = exchange.getRequestMethod();
            if (parts == null && "GET".equals(method)) {
                absenceProbes.incrementAndGet();
                xml(exchange, 404, "<Error><Code>NoSuchUpload</Code><Message>Upload finished</Message></Error>");
            } else if (parts == null) {
                exchange.sendResponseHeaders(404, -1);
            } else if ("PUT".equals(method)) {
                writePart(exchange, id, Integer.parseInt(query.get("partNumber")), parts);
            } else if ("POST".equals(method)) {
                complete(exchange, id, parts);
            } else if ("DELETE".equals(method)) {
                aborts.incrementAndGet();
                var pause = abortPause;
                if (pause != null) pause.waitForRelease();
                retire(id, parts);
                exchange.sendResponseHeaders(204, -1);
            } else {
                exchange.sendResponseHeaders(400, -1);
            }
        }

        private void writePart(HttpExchange exchange, String id, int number, Map<Integer, Path> parts)
                throws IOException {
            var target = directory.resolve("oss-part-" + id + "-" + number);
            CRC64 crc = new CRC64();
            var digest = Sha256Digests.sha256();
            try (var output = Files.newOutputStream(target); var input = exchange.getRequestBody()) {
                byte[] buffer = new byte[BUFFER_BYTES];
                for (int count; (count = input.read(buffer)) != -1;) {
                    crc.update(buffer, 0, count);
                    digest.update(buffer, 0, count);
                    output.write(buffer, 0, count);
                }
            }
            parts.put(number, target);
            partWrites.incrementAndGet();
            var pause = partPause;
            if (pause != null) pause.waitForRelease();
            var headers = exchange.getResponseHeaders();
            headers.set("ETag", "\"" + HexFormat.of().formatHex(digest.digest()) + "\"");
            headers.set("x-oss-hash-crc64ecma", Long.toUnsignedString(crc.getValue()));
            exchange.sendResponseHeaders(200, -1);
        }

        private void complete(HttpExchange exchange, String id, Map<Integer, Path> parts) throws IOException {
            try (var input = exchange.getRequestBody()) {
                String manifest = new String(input.readNBytes(16 * 1024), StandardCharsets.UTF_8);
                if (!manifest.contains("<PartNumber>1</PartNumber>")
                        || !manifest.contains("<PartNumber>2</PartNumber>")) {
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
            }
            var pause = completePause;
            if (pause != null) pause.waitForRelease();
            try (var output = Files.newOutputStream(published)) {
                for (var part : new TreeMap<>(parts).values()) Files.copy(part, output);
            }
            retire(id, parts);
            completions.incrementAndGet();
            exchange.getResponseHeaders().set("x-oss-version-id", VERSION);
            exchange.getResponseHeaders().set("x-oss-server-side-encryption", "AES256");
            xml(exchange, 200, "<CompleteMultipartUploadResult><Bucket>" + BUCKET + "</Bucket><Key>" + KEY
                    + "</Key><ETag>" + TAG + "</ETag></CompleteMultipartUploadResult>");
        }

        private void retire(String id, Map<Integer, Path> parts) throws IOException {
            for (var part : parts.values()) Files.delete(part);
            sessions.remove(id);
        }

        private void head(HttpExchange exchange, String version) throws IOException {
            heads.incrementAndGet();
            lastHeadVersion = version;
            metadata(exchange, Files.size(published));
            exchange.sendResponseHeaders(200, -1);
        }

        private void get(HttpExchange exchange, String version) throws IOException {
            lastGetVersion = version;
            long size = Files.size(published);
            var range = exchange.getRequestHeaders().getFirst("Range");
            if (!VERSION.equals(version) || range == null || !range.startsWith("bytes=")) {
                exchange.sendResponseHeaders(400, -1);
                return;
            }
            String[] bounds = range.substring("bytes=".length()).split("-", 2);
            long start = Long.parseLong(bounds[0]);
            long end = Long.parseLong(bounds[1]);
            long remaining = end - start + 1;
            metadata(exchange, remaining);
            exchange.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + end + "/" + size);
            exchange.sendResponseHeaders(206, remaining);
            try (var source = Files.newInputStream(published)) {
                source.skipNBytes(start);
                byte[] buffer = new byte[BUFFER_BYTES];
                while (remaining > 0) {
                    int count = source.read(buffer, 0, (int) Math.min(remaining, buffer.length));
                    if (count < 1) throw new IOException("Fixture file ended before the requested bytes");
                    exchange.getResponseBody().write(buffer, 0, count);
                    remaining -= count;
                }
            }
        }

        private static void metadata(HttpExchange exchange, long length) {
            var headers = exchange.getResponseHeaders();
            headers.set("Content-Length", Long.toString(length));
            headers.set("Content-Type", "application/octet-stream");
            headers.set("Last-Modified", "Mon, 30 Nov 2026 00:00:00 GMT");
            headers.set("ETag", TAG);
            headers.set("x-oss-server-side-encryption", "AES256");
            headers.set("x-oss-version-id", VERSION);
        }

        private static Map<String, String> parseQuery(String query) {
            var result = new java.util.HashMap<String, String>();
            if (query != null) {
                for (String part : query.split("&")) {
                    String[] pair = part.split("=", 2);
                    result.put(pair[0], pair.length == 2
                            ? URLDecoder.decode(pair[1], StandardCharsets.UTF_8) : "");
                }
            }
            return result;
        }

        private static void xml(HttpExchange exchange, int code, String content) throws IOException {
            byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/xml");
            exchange.sendResponseHeaders(code, bytes.length);
            exchange.getResponseBody().write(bytes);
        }

        @Override
        public void close() throws IOException {
            server.stop(0);
            providerThreads.shutdownNow();
            authority.close();
        }
    }
}

package org.pangrova.worker.copy;

import org.pangrova.common.enums.StagePublicationMode;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilitySigner;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.s3.object.S3ObjectStoreAccessor;
import org.pangrova.filesystem.s3.blob.S3BlobStorage;
import org.pangrova.protocol.v2.StageResourceGrant;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual S3 SDK HTTP protocol, immutable version and managed readback; not a cloud provider qualification. */
class StageManagedFileCopyTest {
    @TempDir Path directory;
    private static final byte[] SOURCE = "pinned old file".getBytes(StandardCharsets.UTF_8);

    @Test
    void exactSealedVersionIsCopiedAndRecoveredWithoutReadingLatestSource() throws Exception {
        var sourceReads = new AtomicInteger();
        var managedWrites = new AtomicInteger();
        var managedBody = new AtomicReference<byte[]>();
        var sourceQuery = new AtomicReference<String>();
        var sourceHeads = new AtomicInteger();
        var historicEtag = new AtomicReference<>("\"old-etag\"");
        var missing = new AtomicInteger(404);
        var prepared = new AtomicReference<StageImportManifest.CopyReceipt>();
        var verified = new AtomicReference<StageImportManifest.VerifiedCopy>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var executor = java.util.concurrent.Executors.newCachedThreadPool();
        server.setExecutor(executor);
        server.createContext("/", exchange -> {
            try (exchange) {
                var headers = exchange.getResponseHeaders();
                if (exchange.getRequestURI().getPath().startsWith("/incoming/")) {
                    assertThat(exchange.getRequestURI().getPath()).isEqualTo("/incoming/data/stage/a.png");
                    sourceQuery.set(exchange.getRequestURI().getRawQuery());
                    if (!"versionId=v1".equals(sourceQuery.get())) {
                        exchange.sendResponseHeaders(412, -1);
                        return;
                    }
                    if ("HEAD".equals(exchange.getRequestMethod())) {
                        sourceHeads.incrementAndGet();
                        headers.set("ETag", historicEtag.get());
                        headers.set("x-amz-version-id", "v1");
                        headers.set("Content-Length", Integer.toString(SOURCE.length));
                        headers.set("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT");
                        exchange.sendResponseHeaders(200, -1);
                        return;
                    }
                    sourceReads.incrementAndGet();
                    headers.set("x-amz-version-id", "v1");
                    headers.set("ETag", "\"old-etag\"");
                    headers.set("Content-Range", "bytes 0-" + (SOURCE.length - 1) + "/" + SOURCE.length);
                    exchange.sendResponseHeaders(206, SOURCE.length);
                    exchange.getResponseBody().write(SOURCE);
                } else if ("PUT".equals(exchange.getRequestMethod())) {
                    if (prepared.get() == null) throw new IllegalStateException("Managed PUT preceded retention");
                    byte[] body = exchange.getRequestBody().readAllBytes();
                    if ("aws-chunked".equals(exchange.getRequestHeaders().getFirst("Content-Encoding"))) {
                        body = decodeAwsChunks(body);
                    }
                    managedBody.set(body);
                    managedWrites.incrementAndGet();
                    headers.set("ETag", "\"managed\"");
                    exchange.sendResponseHeaders(200, -1);
                } else if (managedBody.get() == null) {
                    exchange.sendResponseHeaders(missing.get(), -1);
                } else {
                    byte[] bytes = managedBody.get();
                    headers.set("x-amz-meta-sha256", Sha256Digests.sha256Hex(bytes));
                    headers.set("x-amz-meta-content-length", Integer.toString(bytes.length));
                    headers.set("x-amz-server-side-encryption", "AES256");
                    headers.set("Content-Length", Integer.toString(bytes.length));
                    if ("HEAD".equals(exchange.getRequestMethod())) {
                        exchange.sendResponseHeaders(200, -1);
                    } else {
                        headers.set("Content-Range", "bytes 0-" + (bytes.length - 1) + "/" + bytes.length);
                        exchange.sendResponseHeaders(206, bytes.length);
                        exchange.getResponseBody().write(bytes);
                    }
                }
            }
        });
        server.start();
        try (var client = client(server);
             var managed = new S3BlobStorage(client, new S3BlobStorage.Settings(
                     "managed", "us-east-1", null, "", new S3BlobStorage.Encryption(
                     ServerSideEncryption.AES256, ""), "", true));
             var signer = new ManagedFileCapabilitySigner(new byte[32])) {
            var stager = new VersionedCopyStager(managed, directory, 1024);
            var profile = new StorageProfile("profile", StorageType.S3, "incoming", "data/", "http://127.0.0.1:" + server.getAddress().getPort(),
                    "us-east-1", Map.of(), Map.of("path-style-access", "true"));
            var sourceLocation = new ObjectLocation(profile, "data/stage");
            var entry = new StageImportManifest.Source("a.png", "v1", "\"old-etag\"", SOURCE.length);
            var manifest = new StageImportManifest(UUID.randomUUID(), "tenant", "alice", "execution",
                    UUID.randomUUID(), Instant.EPOCH, "profile", UUID.randomUUID(), 1, "table",
                    managed.backendIdentitySha256(), StagePublicationMode.GOVERNED_CONTENT, Instant.EPOCH, List.of(entry));
            var sink = new VersionedCopyStager.StageReceiptSink() {
                @Override public void prepared(StageImportManifest.CopyReceipt receipt) { prepared.set(receipt); }
                @Override public void verified(StageImportManifest.VerifiedCopy receipt) { verified.set(receipt); }
            };
            historicEtag.set("\"different-etag\"");
            assertThatThrownBy(() -> stager.stageManagedFile(() -> S3ObjectStoreAccessor.forScopedClient(client, profile), sourceLocation, manifest.copyScope(entry.sha256()), null,
                    "image/png", signer, sink, budget())).isInstanceOf(java.io.IOException.class)
                    .hasMessageContaining("ETag");
            assertThat(sourceReads.get()).isZero();
            assertThat(prepared.get()).isNull();
            historicEtag.set("\"old-etag\"");
            var first = stager.stageManagedFile(() -> S3ObjectStoreAccessor.forScopedClient(client, profile), sourceLocation, manifest.copyScope(entry.sha256()),
                    null, "image/png", signer, sink, budget());
            assertThat(sourceQuery.get()).contains("versionId=v1");
            assertThat(sourceHeads.get()).isEqualTo(2);
            assertThat(first.receipt().object().checksum()).isEqualTo(Sha256Digests.sha256Hex(SOURCE));
            assertThat(verified.get()).isEqualTo(first);
            assertThat(managedBody.get()).isEqualTo(SOURCE);
            assertThat(sourceReads.get()).isEqualTo(1);
            assertThat(managedWrites.get()).isEqualTo(1);

            var recovered = stager.stageManagedFile(() -> S3ObjectStoreAccessor.forScopedClient(client, profile), sourceLocation, manifest.copyScope(entry.sha256()),
                    prepared.get(), "image/png", signer, sink, budget());
            assertThat(recovered).isEqualTo(first);
            assertThat(sourceReads.get()).isEqualTo(1);

            managedBody.set(null);
            missing.set(403);
            assertThatThrownBy(() -> stager.stageManagedFile(() -> S3ObjectStoreAccessor.forScopedClient(client, profile), sourceLocation, manifest.copyScope(entry.sha256()),
                    prepared.get(), "image/png", signer, sink, budget())).isInstanceOf(java.io.IOException.class);
            assertThat(sourceReads.get()).isEqualTo(1);
            missing.set(404);
            assertThat(stager.stageManagedFile(() -> S3ObjectStoreAccessor.forScopedClient(client, profile), sourceLocation, manifest.copyScope(entry.sha256()),
                    prepared.get(), "image/png", signer, sink, budget())).isEqualTo(first);
            assertThat(sourceReads.get()).isEqualTo(2);
        } finally {
            server.stop(0);
            executor.shutdownNow();
        }
    }

    @Test
    void largeStageSourceUsesPinnedRangesAndSharedMultipartBeforeWholeDigestReadback() throws Exception {
        int mib = 1024 * 1024;
        byte[] content = new byte[9 * mib];
        new java.util.Random(21).nextBytes(content);
        String sha = Sha256Digests.sha256Hex(content);
        var sourceRanges = new java.util.ArrayList<String>();
        var managedRanges = new java.util.ArrayList<String>();
        var partBodies = new java.io.ByteArrayOutputStream();
        var prepared = new AtomicReference<StageImportManifest.CopyReceipt>();
        var opened = new AtomicReference<ManagedBlobStorage.MultipartHandle>();
        var settled = new AtomicReference<ManagedBlobStorage.MultipartResolution>();
        var verified = new AtomicReference<StageImportManifest.VerifiedCopy>();
        var publication = new AtomicReference<byte[]>();
        var wrongVersion = new java.util.concurrent.atomic.AtomicBoolean();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                var headers = exchange.getResponseHeaders();
                String method = exchange.getRequestMethod();
                String query = exchange.getRequestURI().getRawQuery();
                boolean source = exchange.getRequestURI().getPath().startsWith("/incoming/");
                if (source && "HEAD".equals(method)) {
                    assertThat(exchange.getRequestURI().getPath()).isEqualTo("/incoming/data/stage/large.pdf");
                    if (!"versionId=v1".equals(query)) throw new java.io.IOException("Unpinned source stat");
                    headers.set("Content-Length", Integer.toString(content.length));
                    headers.set("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT");
                    headers.set("x-amz-version-id", "v1");
                    headers.set("ETag", "\"opaque-etag\"");
                    exchange.sendResponseHeaders(200, -1);
                } else if (source || "GET".equals(method)) {
                    String range = exchange.getRequestHeaders().getFirst("Range");
                    (source ? sourceRanges : managedRanges).add(range);
                    if (source) {
                        assertThat(exchange.getRequestURI().getPath()).isEqualTo("/incoming/data/stage/large.pdf");
                        if (!"versionId=v1".equals(query)) {
                            throw new java.io.IOException("Unpinned large source range");
                        }
                        headers.set("x-amz-version-id", wrongVersion.get() && sourceRanges.size() == 2
                                ? "replaced-version" : "v1");
                        headers.set("ETag", "\"opaque-etag\"");
                    } else {
                        headers.set("x-amz-meta-sha256", sha);
                        headers.set("x-amz-meta-content-length", Integer.toString(content.length));
                        headers.set("x-amz-server-side-encryption", "AES256");
                    }
                    var boundaries = range.substring("bytes=".length()).split("-", 2);
                    int offset = Integer.parseInt(boundaries[0]);
                    int end = Integer.parseInt(boundaries[1]);
                    byte[] bytes = source ? content : publication.get();
                    headers.set("Content-Range", "bytes " + offset + "-" + end + "/" + bytes.length);
                    exchange.sendResponseHeaders(206, end - offset + 1);
                    exchange.getResponseBody().write(bytes, offset, end - offset + 1);
                } else if ("HEAD".equals(method)) {
                    if (publication.get() == null) {
                        exchange.sendResponseHeaders(404, -1);
                    } else {
                        headers.set("Content-Length", Integer.toString(content.length));
                        headers.set("x-amz-meta-sha256", sha);
                        headers.set("x-amz-meta-content-length", Integer.toString(content.length));
                        headers.set("x-amz-server-side-encryption", "AES256");
                        exchange.sendResponseHeaders(200, -1);
                    }
                } else if ("POST".equals(method) && query.startsWith("uploads")) {
                    if (prepared.get() == null) throw new java.io.IOException("Upload before durable content hold");
                    xml(exchange, "<InitiateMultipartUploadResult><Bucket>managed</Bucket><Key>copy</Key>"
                            + "<UploadId>stage-upload</UploadId></InitiateMultipartUploadResult>");
                } else if ("PUT".equals(method)) {
                    if (opened.get() == null) throw new java.io.IOException("Part before durable upload owner");
                    byte[] bytes = exchange.getRequestBody().readAllBytes();
                    if ("aws-chunked".equals(exchange.getRequestHeaders().getFirst("Content-Encoding"))) {
                        bytes = decodeAwsChunks(bytes);
                    }
                    partBodies.write(bytes);
                    String checksum = java.util.Base64.getEncoder().encodeToString(
                            Sha256Digests.sha256().digest(bytes));
                    if (!checksum.equals(exchange.getRequestHeaders().getFirst("x-amz-checksum-sha256"))) {
                        throw new java.io.IOException("Managed part checksum differs");
                    }
                    headers.set("x-amz-checksum-sha256", checksum);
                    headers.set("ETag", "\"part\"");
                    exchange.sendResponseHeaders(200, -1);
                } else if ("POST".equals(method) && query.contains("uploadId")) {
                    if (!"*".equals(exchange.getRequestHeaders().getFirst("If-None-Match"))) {
                        throw new java.io.IOException("Managed completion missing conditional publication");
                    }
                    exchange.getRequestBody().readAllBytes();
                    publication.set(partBodies.toByteArray());
                    headers.set("x-amz-version-id", "managed-version");
                    xml(exchange, "<CompleteMultipartUploadResult><ETag>managed</ETag></CompleteMultipartUploadResult>");
                } else {
                    throw new java.io.IOException("Unexpected large Stage request");
                }
            }
        });
        server.start();
        try (var sdk = client(server);
             var storage = new S3BlobStorage(sdk, new S3BlobStorage.Settings("managed", "us-east-1", null,
                     "", new S3BlobStorage.Encryption(ServerSideEncryption.AES256, ""), "", true));
             var signer = new ManagedFileCapabilitySigner(new byte[32])) {
            var stager = new VersionedCopyStager(storage, directory, content.length);
            var profile = new StorageProfile("profile", StorageType.S3, "incoming", "data/", "http://127.0.0.1:" + server.getAddress().getPort(),
                    "us-east-1", Map.of(), Map.of("path-style-access", "true"));
            var sourceLocation = new ObjectLocation(profile, "data/stage");
            var entry = new StageImportManifest.Source("large.pdf", "v1", "\"opaque-etag\"", content.length);
            var scope = new StageImportManifest.CopyScope("tenant", "profile", storage.backendIdentitySha256(), entry);
            var sink = new VersionedCopyStager.StageReceiptSink() {
                @Override public void prepared(StageImportManifest.CopyReceipt receipt) { prepared.set(receipt); }
                @Override public void verified(StageImportManifest.VerifiedCopy receipt) { verified.set(receipt); }
                @Override public void multipartOpened(ManagedBlobStorage.MultipartHandle receipt) { opened.set(receipt); }
                @Override public void multipartResolved(ManagedBlobStorage.MultipartResolution receipt) {
                    settled.set(receipt);
                }
            };
            wrongVersion.set(true);
            assertThatThrownBy(() -> stager.stageManagedFile(() -> S3ObjectStoreAccessor.forScopedClient(sdk, profile), sourceLocation, scope,
                    null, "application/pdf", signer, sink, largeBudget(content.length))).isInstanceOf(java.io.IOException.class);
            assertThat(prepared.get()).isNull();
            assertThat(opened.get()).isNull();
            sourceRanges.clear();
            wrongVersion.set(false);
            var budget = largeBudget(content.length);
            var copied = stager.stageManagedFile(() -> S3ObjectStoreAccessor.forScopedClient(sdk, profile), sourceLocation, scope,
                    null, "application/pdf", signer, sink, budget);
            assertThat(sourceRanges).containsExactly("bytes=0-8388607", "bytes=8388608-9437183");
            assertThat(managedRanges).containsExactlyElementsOf(sourceRanges);
            assertThat(publication.get()).isEqualTo(content);
            assertThat(copied.receipt().object().checksum()).isEqualTo(sha);
            assertThat(verified.get()).isEqualTo(copied);
            assertThat(settled.get().authoredVersion()).isEqualTo("managed-version");
            assertThat(budget.usage().getObjectStoreReadBytes()).isEqualTo(2L * content.length);
            assertThat(budget.usage().getObjectStoreWriteBytes()).isEqualTo(content.length);
            assertThat(budget.usage().getSpillBytes()).isEqualTo(content.length);
        } finally {
            server.stop(0);
        }
    }

    private static void xml(com.sun.net.httpserver.HttpExchange exchange, String body) throws java.io.IOException {
        byte[] content = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/xml");
        exchange.sendResponseHeaders(200, content.length);
        exchange.getResponseBody().write(content);
    }

    private static CopyPreparation largeBudget(long bytes) {
        return new CopyPreparation(StageResourceGrant.newBuilder().setGrantId("stage-large-grant").setCpuSlots(1)
                .setJvmHeapBytes(StageImportManifest.preparationHeapBytes(bytes, false))
                .setObjectStoreReadBytes(2 * bytes)
                .setObjectStoreWriteBytes(bytes).setSpillBytes(bytes).build(),
                System.currentTimeMillis() + 30_000, Clock.systemUTC());
    }

    /** Local protocol server unwraps SDK streaming checksums, just as S3 does before object storage. */
    private static byte[] decodeAwsChunks(byte[] wire) throws java.io.IOException {
        var input = new java.io.ByteArrayInputStream(wire);
        var output = new java.io.ByteArrayOutputStream();
        while (true) {
            var line = new java.io.ByteArrayOutputStream();
            int value;
            while ((value = input.read()) >= 0 && value != '\r') line.write(value);
            if (value < 0 || input.read() != '\n') throw new java.io.IOException("Missing AWS chunk header");
            int length = Integer.parseInt(line.toString(StandardCharsets.US_ASCII).split(";", 2)[0], 16);
            if (length == 0) return output.toByteArray();
            byte[] chunk = input.readNBytes(length);
            if (chunk.length != length || input.read() != '\r' || input.read() != '\n') {
                throw new java.io.IOException("Truncated AWS chunk");
            }
            output.write(chunk);
        }
    }

    private static S3Client client(HttpServer server) {
        return S3Client.builder().region(Region.US_EAST_1)
                .endpointOverride(URI.create("http://127.0.0.1:" + server.getAddress().getPort()))
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                        "stage-fixture", "stage-fixture-secret")))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                .overrideConfiguration(config -> config.apiCallTimeout(Duration.ofSeconds(4)))
                .httpClientBuilder(Apache5HttpClient.builder()).build();
    }

    private static CopyPreparation budget() {
        return new CopyPreparation(StageResourceGrant.newBuilder().setGrantId("stage-grant").setCpuSlots(1)
                .setJvmHeapBytes(1024 * 1024).setObjectStoreReadBytes(1024 * 1024)
                .setObjectStoreWriteBytes(1024 * 1024).setSpillBytes(1024 * 1024).build(),
                System.currentTimeMillis() + 30_000, Clock.systemUTC());
    }
}

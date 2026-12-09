package org.pangrova.worker.copy;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Official OSS client and actual large disk-backed source, with the real Worker Stage draft path. */
class StageLargeOssSpoolTest {
    private static final long SIZE = 72L * 1024 * 1024 + 137;
    private static final int BUFFER_BYTES = 64 * 1024;
    private static final String BUCKET = "test-bucket";
    private static final String ROOT = "incoming";
    private static final String FILE = "video.mp4";

    @TempDir Path directory;

    @Test
    void largeHistoricalMediaUsesSharedExactWindowsAndActualPrivateStageSpool() throws Exception {
        Path original = directory.resolve("source");
        String expected = writePattern(original);
        try (var endpoint = new DiskVersionedSource(directory);
                var provider = endpoint.provider()) {
            var location = endpoint.location();
            var accessor = provider.accessor(location.profile());
            ExactObjectRevision revision;
            try (var input = Files.newInputStream(original)) {
                revision = accessor.putReservedRevision(location, FILE, input, SIZE, "video/mp4");
            }
            var originalStat = accessor.statRevision(location, revision);
            // A later normal upload at the same logical name does not change the source version.
            byte[] replacement = {1, 2, 3};
            var newer = accessor.putReservedRevision(location, FILE, new ByteArrayInputStream(replacement),
                    replacement.length, "video/mp4");
            assertThat(newer.versionId()).isNotEqualTo(revision.versionId());

            var scope = new StageImportManifest.CopyScope("tenant", location.profile().name(),
                    location.revisionScopeSha256(), new StageImportManifest.Source(FILE, revision.versionId(),
                    originalStat.etag(), SIZE));
            var grant = StageResourceGrant.newBuilder().setJvmHeapBytes(2L * 1024 * 1024)
                    .setObjectStoreReadBytes(2 * SIZE).setObjectStoreWriteBytes(SIZE).setSpillBytes(SIZE).build();
            var clock = Clock.systemUTC();
            var budget = new CopyPreparation(grant, clock.millis() + Duration.ofMinutes(2).toMillis(), clock);
            long deadline = VersionedCopyStager.beginStage(scope, location.revisionScopeSha256(),
                    SIZE, Duration.ofMinutes(2).toNanos(), budget);
            Path drafts = Files.createDirectory(directory.resolve("drafts"));
            var request = new VersionedCopyStager.DraftSource(location, revision, scope, null, "video/mp4");
            var receipt = VersionedCopyStager.withStageDraft(() -> accessor, request, drafts, deadline, budget,
                    (selected, draft) -> {
                        assertThat(Files.size(draft)).isEqualTo(SIZE);
                        assertThat(checksum(draft)).isEqualTo(expected);
                        assertThat(selected.object().checksum()).isEqualTo(expected);
                        assertThat(selected.mimeType()).isEqualTo("video/mp4");
                        return selected;
                    });
            assertThat(receipt.object().size()).isEqualTo(SIZE);
            assertThat(budget.usage().getObjectStoreReadBytes()).isEqualTo(SIZE);
            assertThat(budget.usage().getSpillBytes()).isEqualTo(SIZE);
            assertThat(budget.usage().getObjectStoreWriteBytes()).isZero();
            assertThat(budget.resourcesReleased()).isTrue();
            try (var entries = Files.list(drafts)) {
                assertThat(entries.toList()).isEmpty();
            }
            verifyWindows(endpoint.ranges, revision.versionId());

            // The independent exact readback shares the same range loop and byte identity.
            var admitted = new ArrayList<Long>();
            int previous = endpoint.ranges.size();
            String digest = ExactObjectRangeTransfer.digestReservedRevision(accessor, location, revision, FILE,
                    ExactObjectRangeTransfer.MAX_RANGE_BYTES, admitted::add, () -> {});
            assertThat(digest).isEqualTo(expected);
            assertThat(admitted.stream().mapToLong(Long::longValue).sum()).isEqualTo(SIZE);
            verifyWindows(endpoint.ranges.subList(previous, endpoint.ranges.size()), revision.versionId());
        }
    }

    private static void verifyWindows(List<Window> windows, String version) {
        long offset = 0;
        for (var window : windows) {
            assertThat(window.version()).isEqualTo(version);
            assertThat(window.offset()).isEqualTo(offset);
            assertThat(window.length()).isEqualTo(Math.min(ExactObjectRangeTransfer.MAX_RANGE_BYTES, SIZE - offset));
            offset += window.length();
        }
        assertThat(offset).isEqualTo(SIZE);
        assertThat(windows).hasSize(10);
    }

    private static String writePattern(Path path) throws IOException {
        byte[] buffer = new byte[BUFFER_BYTES];
        var digest = Sha256Digests.sha256();
        try (var output = Files.newOutputStream(path)) {
            for (long offset = 0; offset < SIZE;) {
                int count = (int) Math.min(buffer.length, SIZE - offset);
                Arrays.fill(buffer, (byte) ((offset / BUFFER_BYTES) % 251));
                output.write(buffer, 0, count);
                digest.update(buffer, 0, count);
                offset += count;
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static String checksum(Path path) throws IOException {
        var digest = Sha256Digests.sha256();
        try (var input = Files.newInputStream(path)) {
            byte[] buffer = new byte[BUFFER_BYTES];
            for (int count; (count = input.read(buffer)) != -1;) digest.update(buffer, 0, count);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private record Window(String version, long offset, long length) {}

    /** Disk-backed local protocol fixture; no payload-sized allocation or cloud qualification claim. */
    private static final class DiskVersionedSource implements AutoCloseable {
        private final TestTlsAuthority authority;
        private final HttpsServer server;
        private final Path directory;
        private final AtomicInteger sequence = new AtomicInteger();
        private final Map<String, Path> versions = new ConcurrentHashMap<>();
        private final List<Window> ranges = new CopyOnWriteArrayList<>();

        private DiskVersionedSource(Path directory) throws Exception {
            this.directory = directory;
            authority = new TestTlsAuthority(directory);
            HttpsServer opened = null;
            try {
                var identity = authority.issue("oss", "localhost", false);
                opened = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
                opened.setHttpsConfigurator(new HttpsConfigurator(
                        TestHttpsEndpoint.serverContext(authority.root(), identity)));
                opened.createContext("/", this::serve);
                opened.start();
                server = opened;
            } catch (Exception | Error failure) {
                if (opened != null) opened.stop(0);
                authority.close();
                throw failure;
            }
        }

        ObjectLocation location() {
            var profile = new StorageProfile("incoming", StorageType.OSS, BUCKET, ROOT,
                    "https://localhost:" + server.getAddress().getPort(), "cn-hangzhou", Map.of(),
                    Map.of("path-style-access", "true"));
            return new ObjectLocation(profile, ROOT);
        }

        OssObjectStoreAccessorProvider provider() throws Exception {
            return new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("test-id", "test-secret"),
                    TestHttpsEndpoint.trustContext(authority.root()));
        }

        private void serve(HttpExchange exchange) throws IOException {
            try (exchange) {
                String path = exchange.getRequestURI().getPath();
                String query = exchange.getRequestURI().getRawQuery();
                String method = exchange.getRequestMethod();
                if (query != null && query.startsWith("versioning")) {
                    byte[] xml = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
                            .getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/xml");
                    exchange.sendResponseHeaders(200, xml.length);
                    exchange.getResponseBody().write(xml);
                    return;
                }
                if (!path.equals("/" + BUCKET + "/" + ROOT + "/" + FILE)) {
                    throw new IOException("Unexpected fixture path");
                }
                if ("PUT".equals(method)) put(exchange);
                else read(exchange, query, method);
            }
        }

        private void put(HttpExchange exchange) throws IOException {
            String version = "version-" + sequence.incrementAndGet();
            Path stored = directory.resolve(version);
            var crc = new CRC64();
            try (var input = exchange.getRequestBody(); var output = Files.newOutputStream(stored)) {
                byte[] buffer = new byte[BUFFER_BYTES];
                for (int count; (count = input.read(buffer)) != -1;) {
                    crc.update(buffer, 0, count);
                    output.write(buffer, 0, count);
                }
            }
            versions.put(version, stored);
            var headers = exchange.getResponseHeaders();
            headers.set("x-oss-hash-crc64ecma", Long.toUnsignedString(crc.getValue()));
            headers.set("x-oss-server-side-encryption", "AES256");
            headers.set("x-oss-version-id", version);
            headers.set("ETag", tag(version));
            exchange.sendResponseHeaders(200, -1);
        }

        private void read(HttpExchange exchange, String query, String method) throws IOException {
            if (query == null || !query.startsWith("versionId=")) throw new IOException("Expected historical version");
            String version = query.substring("versionId=".length());
            Path stored = versions.get(version);
            if (stored == null) throw new IOException("Missing version");
            long size = Files.size(stored);
            var headers = exchange.getResponseHeaders();
            headers.set("x-oss-server-side-encryption", "AES256");
            headers.set("x-oss-version-id", version);
            headers.set("ETag", tag(version));
            headers.set("Last-Modified", "Mon, 30 Nov 2026 00:00:00 GMT");
            headers.set("Content-Type", "video/mp4");
            if ("HEAD".equals(method)) {
                headers.set("Content-Length", Long.toString(size));
                exchange.sendResponseHeaders(200, -1);
                return;
            }
            String range = exchange.getRequestHeaders().getFirst("Range");
            if (!"GET".equals(method) || range == null || !range.startsWith("bytes=")) {
                throw new IOException("Expected bounded historical range");
            }
            String[] bounds = range.substring("bytes=".length()).split("-", 2);
            long start = Long.parseLong(bounds[0]);
            long end = Long.parseLong(bounds[1]);
            long count = end - start + 1;
            ranges.add(new Window(version, start, count));
            headers.set("Content-Range", "bytes " + start + "-" + end + "/" + size);
            exchange.sendResponseHeaders(206, count);
            try (var input = Files.newInputStream(stored)) {
                input.skipNBytes(start);
                byte[] buffer = new byte[BUFFER_BYTES];
                while (count > 0) {
                    int read = input.read(buffer, 0, (int) Math.min(buffer.length, count));
                    if (read < 1) throw new IOException("Fixture ended before its range");
                    exchange.getResponseBody().write(buffer, 0, read);
                    count -= read;
                }
            }
        }

        private static String tag(String version) { return "\"" + version + "-tag\""; }

        @Override public void close() throws IOException {
            server.stop(0);
            authority.close();
        }
    }
}

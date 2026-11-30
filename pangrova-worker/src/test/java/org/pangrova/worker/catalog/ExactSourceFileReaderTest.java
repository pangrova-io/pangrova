package org.pangrova.worker.catalog;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.filesystem.oss.blob.OssObjectStoreAccessorProvider;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.OssExecutionSettings;
import org.pangrova.protocol.v2.PrefetchArtifactsRequest;
import org.pangrova.protocol.v2.S3ExecutionSettings;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.jni.NativeCommandBuilder;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual shared S3 and OSS V4 SDK protocol range proof, not full Native or cloud qualification. */
class ExactSourceFileReaderTest {
    private static final long SIZE = 100L * 1024 * 1024 * 1024;
    private static final long OFFSET = (1L << 33) + 123;
    private static final int COUNT = 128 * 1024 + 3;
    @TempDir Path directory;

    @Test
    void sharedS3ReaderChargesHistoricalRangesBeforeIoAndNeverWarmsLatestPath() throws Exception {
        try (var fixture = new Fixture(StorageType.S3, directory)) {
            exercise(fixture);
            assertThat(fixture.auth).allSatisfy(value -> assertThat(value).startsWith("AWS4-HMAC-SHA256"));
            var stripped = fixture.split.toBuilder().clearExactSourceRevision().build();
            for (DataSplit split : List.of(fixture.split, stripped)) {
                assertThatThrownBy(() -> WorkerNativeStorageTasks.prepare(
                        TaskRequest.newBuilder().addSplits(split).build(), null))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> NativeCommandBuilder.prefetchArtifacts(
                        PrefetchArtifactsRequest.newBuilder().addSplits(split).build()))
                        .isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    @Test
    void sharedOssReaderUsesItsOwnV4SdkAndHistoricalRangeWithoutS3Alias() throws Exception {
        try (var fixture = new Fixture(StorageType.OSS, directory)) {
            exercise(fixture);
            assertThat(fixture.auth).allSatisfy(value -> assertThat(value).startsWith("OSS4-HMAC-SHA256"));
            var wrong = fixture.storage.toBuilder().clearOss().setS3(S3ExecutionSettings.newBuilder()
                    .setAccessKey("fixture").setSecretKey("fixture-secret").setEndpoint(fixture.endpoint)
                    .setRegion("cn-hangzhou").setTlsEnabled(true).setPathStyleAccess(true)).build();
            int requests = fixture.calls.size();
            assertThatThrownBy(() -> ExactSourceFileReader.open(fixture.split, wrong, size -> {}, () -> {},
                            fixture.providers()))
                    .isInstanceOf(RuntimeException.class);
            assertThat(fixture.calls).hasSize(requests);
        }
    }

    @Test
    void cancellationAfterReservationOrDuringActualRangeCannotPublishPartialBytes() throws Exception {
        try (var fixture = new Fixture(StorageType.S3, directory)) {
            var cancelled = new java.util.concurrent.atomic.AtomicBoolean();
            Runnable checkpoint = () -> {
                if (cancelled.get()) throw new IllegalStateException("owner cancelled");
            };
            try (var first = ExactSourceFileReader.open(fixture.split, fixture.storage,
                    count -> cancelled.set(true), checkpoint)) {
                var output = ByteBuffer.allocate(10);
                assertThatThrownBy(() -> first.readAt(0, 10, output)).hasMessageContaining("owner cancelled");
                assertThat(output.position()).isZero();
                assertThat(fixture.calls).containsExactly("HEAD versionId=original null");
            }
            // Cancel after the real version-specific GET reached the provider, before publishing the range.
            int afterFirst = fixture.calls.size();
            var charged = new AtomicLong();
            try (var second = ExactSourceFileReader.open(fixture.split, fixture.storage, charged::addAndGet,
                    () -> {
                        if (fixture.calls.size() > afterFirst + 1) {
                            throw new IllegalStateException("owner cancelled");
                        }
                    })) {
                var output = ByteBuffer.allocateDirect(32);
                assertThatThrownBy(() -> second.readAt(100, 32, output)).hasMessageContaining("owner cancelled");
                assertThat(output.position()).isZero();
                assertThat(charged).hasValue(32);
                assertThat(fixture.calls).containsExactly("HEAD versionId=original null",
                        "HEAD versionId=original null", "GET versionId=original bytes=100-131");
            }
        }
    }

    private static void exercise(Fixture fixture) throws Exception {
        var charged = new AtomicLong();
        var budget = new AtomicLong(COUNT + 25);
        java.util.function.LongConsumer reserve = bytes -> {
            if (bytes > budget.get() - charged.get()) throw new IllegalStateException("grant exhausted");
            charged.addAndGet(bytes);
        };
        var reader = fixture.type == StorageType.S3
                ? ExactSourceFileReader.open(fixture.split, fixture.storage, reserve, () -> {})
                : ExactSourceFileReader.open(fixture.split, fixture.storage, reserve, () -> {}, fixture.providers());
        try (reader) {
            assertThat(reader.size()).isEqualTo(SIZE);
            var body = ByteBuffer.allocateDirect(COUNT + 7);
            body.position(7);
            reader.readAt(OFFSET, COUNT, body);
            assertThat(body.position()).isEqualTo(COUNT + 7);
            byte[] expected = new byte[COUNT];
            for (int i = 0; i < COUNT; i++) expected[i] = pattern(OFFSET + i);
            byte[] actual = new byte[COUNT];
            body.duplicate().position(7).get(actual);
            assertThat(actual).isEqualTo(expected);
            assertThat(charged).hasValue(COUNT);
            assertThat(fixture.calls).containsExactly("HEAD versionId=original null",
                    "GET versionId=original bytes=" + OFFSET + "-" + (OFFSET + COUNT - 1));

            int before = fixture.calls.size();
            assertThatThrownBy(() -> reader.readAt(SIZE - 1, 2, ByteBuffer.allocate(2)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> reader.readAt(0, ExactSourceFileReader.MAX_RANGE_BYTES + 1,
                    ByteBuffer.allocate(1))).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> reader.readAt(0, 26, ByteBuffer.allocate(26)))
                    .hasMessageContaining("grant exhausted");
            assertThat(fixture.calls).hasSize(before);
            assertThat(charged).hasValue(COUNT);

            fixture.badRangeStatus = true;
            var denied = ByteBuffer.allocate(5);
            assertThatThrownBy(() -> reader.readAt(7, 5, denied)).isInstanceOf(Exception.class);
            assertThat(denied.position()).isZero();
            assertThat(charged).hasValue(COUNT + 5);
            fixture.badRangeStatus = false;
            fixture.badRangeVersion = true;
            assertThatThrownBy(() -> reader.readAt(7, 5, denied)).isInstanceOf(Exception.class);
            assertThat(denied.position()).isZero();
            assertThat(charged).hasValue(COUNT + 10);
            fixture.badRangeVersion = false;
            fixture.unavailableRange = true;
            before = fixture.calls.size();
            assertThatThrownBy(() -> reader.readAt(7, 5, denied)).isInstanceOf(Exception.class);
            assertThat(fixture.calls).hasSize(before + 1);
            assertThat(charged).hasValue(COUNT + 15);
            fixture.unavailableRange = false;
            fixture.truncatedRange = true;
            assertThatThrownBy(() -> reader.readAt(7, 5, denied)).isInstanceOf(Exception.class);
            assertThat(denied.position()).isZero();
            assertThat(charged).hasValue(COUNT + 20);
            fixture.truncatedRange = false;
            fixture.overlongRange = true;
            assertThatThrownBy(() -> reader.readAt(7, 5, denied)).isInstanceOf(Exception.class);
            assertThat(denied.position()).isZero();
            assertThat(charged).hasValue(COUNT + 25);
            assertThat(fixture.otherTouched).isFalse();
        }
        assertThatThrownBy(() -> reader.readAt(0, 1, ByteBuffer.allocate(1)))
                .isInstanceOf(IllegalStateException.class);
        int requests = fixture.calls.size();
        var drift = fixture.storage.toBuilder().setWarehouseUri(fixture.root + "-other").build();
        assertThatThrownBy(() -> ExactSourceFileReader.open(fixture.split, drift, reserve, () -> {},
                fixture.providers())).isInstanceOf(RuntimeException.class);
        assertThat(fixture.calls).hasSize(requests);
    }

    private static byte pattern(long position) {
        return (byte) (position % 251);
    }

    private static final class Fixture implements AutoCloseable {
        final StorageType type;
        final HttpServer server;
        final TestTlsAuthority tls;
        final SSLContext trust;
        final String endpoint;
        final String root;
        final DataSplit split;
        final ObjectStoreExecutionBinding storage;
        final List<String> calls = java.util.Collections.synchronizedList(new ArrayList<>());
        final List<String> auth = java.util.Collections.synchronizedList(new ArrayList<>());
        volatile boolean badRangeStatus;
        volatile boolean badRangeVersion;
        volatile boolean unavailableRange;
        volatile boolean truncatedRange;
        volatile boolean overlongRange;
        volatile boolean otherTouched;

        Fixture(StorageType type, Path directory) throws Exception {
            this.type = type;
            if (type == StorageType.OSS) {
                tls = new TestTlsAuthority(directory);
                var identity = tls.issue("exact-source", "localhost", false);
                var https = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
                https.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(tls.root(), identity)));
                server = https;
                trust = trustContext(directory, tls);
                endpoint = "https://localhost:" + server.getAddress().getPort();
            } else {
                tls = null;
                trust = null;
                server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
                endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
            }
            server.createContext("/", this::serve);
            server.start();
            String scheme = type.name().toLowerCase(java.util.Locale.ROOT);
            root = scheme + "://bucket/warehouse";
            String file = root + "/file.parquet";
            String region = type == StorageType.S3 ? "us-east-1" : "cn-hangzhou";
            var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("iceberg")
                    .setCatalogIncarnationId("instance").setCatalogRevision(1)
                    .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32])).build();
            var settings = ObjectStoreExecutionBinding.newBuilder().setCatalog(catalog).setTenantId("tenant")
                    .setWarehouseUri(root);
            if (type == StorageType.S3) {
                settings.setS3(S3ExecutionSettings.newBuilder().setEndpoint(endpoint).setRegion(region)
                        .setPathStyleAccess(true).setAccessKey("fixture").setSecretKey("fixture-secret"));
            } else {
                settings.setOss(OssExecutionSettings.newBuilder().setEndpoint(endpoint).setRegion(region)
                        .setPathStyleAccess(true).setTlsEnabled(true).setAccessKey("fixture").setSecretKey("fixture-secret"));
            }
            storage = settings.build();
            var route = ObjectLocation.forRoot(ExactSourceReadContract.REVISION_PROFILE, type, root,
                    endpoint, region, Map.of(), Map.of("path-style-access", "true"));
            var ordinary = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                    "iceberg", "lake.db.records", "1", file, file, 0, SIZE, Map.of(),
                    FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                            .setIceberg(IcebergSplitDetail.newBuilder().setReadMode(
                                    IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT).setSnapshotId(1)
                                    .setDataFileSizeBytes(SIZE)).build())).toBuilder().setCatalog(catalog).build();
            split = ExactSourceReadContract.attach(ordinary, route.exactRevision("file.parquet", "original", SIZE));
        }

        Function<StorageType, ObjectStoreAccessorProvider> providers() {
            return requested -> {
                if (requested != type) throw new AssertionError("Provider alias attempted");
                return type == StorageType.OSS
                        ? new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture-secret"),
                                trust)
                        : ObjectStoreProviders.open(type, ExactSourceFileReader.class.getClassLoader());
            };
        }

        private void serve(HttpExchange exchange) throws IOException {
            try (exchange) {
                String method = exchange.getRequestMethod();
                String query = exchange.getRequestURI().getRawQuery();
                String range = exchange.getRequestHeaders().getFirst("Range");
                calls.add(method + " " + query + " " + range);
                auth.add(exchange.getRequestHeaders().getFirst("Authorization"));
                if (!"versionId=original".equals(query)
                        || !"/bucket/warehouse/file.parquet".equals(exchange.getRequestURI().getPath())) {
                    otherTouched = true;
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                String header = type == StorageType.S3 ? "x-amz-version-id" : "x-oss-version-id";
                exchange.getResponseHeaders().set(header, badRangeVersion ? "replacement" : "original");
                exchange.getResponseHeaders().set("ETag", "\"receipt\"");
                exchange.getResponseHeaders().set("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
                if ("HEAD".equals(method)) {
                    exchange.getResponseHeaders().set("Content-Length", Long.toString(SIZE));
                    exchange.sendResponseHeaders(200, -1);
                    return;
                }
                if (unavailableRange) {
                    byte[] error = "<Error><Code>SlowDown</Code></Error>".getBytes(
                            java.nio.charset.StandardCharsets.US_ASCII);
                    exchange.sendResponseHeaders(503, error.length);
                    exchange.getResponseBody().write(error);
                    return;
                }
                if (!"GET".equals(method) || range == null || !range.startsWith("bytes=")) {
                    otherTouched = true;
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                String[] limits = range.substring(6).split("-", -1);
                long start = Long.parseLong(limits[0]);
                long end = Long.parseLong(limits[1]);
                int count = Math.toIntExact(end - start + 1);
                exchange.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + end + "/" + SIZE);
                int transmitted = truncatedRange ? count - 1 : overlongRange ? count + 1 : count;
                exchange.sendResponseHeaders(badRangeStatus ? 200 : 206, overlongRange ? count + 1 : count);
                byte[] chunk = new byte[Math.min(count, 64 * 1024)];
                for (int sent = 0; sent < transmitted;) {
                    int bytes = Math.min(chunk.length, transmitted - sent);
                    for (int i = 0; i < bytes; i++) chunk[i] = pattern(start + sent + i);
                    exchange.getResponseBody().write(chunk, 0, bytes);
                    sent += bytes;
                }
            }
        }

        @Override public void close() throws Exception {
            server.stop(0);
            if (tls != null) tls.close();
        }
    }

    private static SSLContext trustContext(Path directory, TestTlsAuthority tls) throws Exception {
        char[] password = "fixture".toCharArray();
        Path file = Files.createTempFile(directory, "trust-", ".jks");
        TestHttpsEndpoint.writeTrustStore(file, tls.root(), password);
        var store = KeyStore.getInstance("JKS");
        try (var input = Files.newInputStream(file)) {
            store.load(input, password);
        }
        var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(store);
        var context = SSLContext.getInstance("TLS");
        context.init(null, trust.getTrustManagers(), null);
        return context;
    }
}

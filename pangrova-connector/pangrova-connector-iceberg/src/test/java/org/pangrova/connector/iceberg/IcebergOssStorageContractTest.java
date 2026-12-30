package org.pangrova.connector.iceberg;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsServer;
import com.sun.net.httpserver.HttpsConfigurator;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.plugin.ManagedInsertFactory;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import javax.net.ssl.SSLContext;
import java.nio.file.Path;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergOssStorageContractTest {
    private static final String BUCKET = "fixture-bucket";
    private static final String ROOT = "oss://" + BUCKET + "/root";
    private static final String ACCESS = "fixture-access";
    private static final String TOKEN = "fixture-token";
    private static final byte[] CONTENT = "metadata".getBytes(StandardCharsets.UTF_8);

    @Test
    void exactScopeAndNoNativeOrAmbientFallback() {
        var config = configuration("https://storage.example");
        try (var io = IcebergScopedFileIO.create(config)) {
            assertThatThrownBy(() -> io.initialize(Map.of("oss.endpoint", "https://other.example")))
                    .hasMessageContaining("cannot be replaced");
            for (String path : List.of("s3://" + BUCKET + "/root/a", "oss://other/root/a",
                    ROOT + "-sibling/a", ROOT + "/a/../b", ROOT + "/a%2fb", ROOT)) {
                assertThatThrownBy(() -> io.newInputFile(path)).isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> io.deletePrefix(ROOT)).hasMessageContaining("entire catalog warehouse");
        }
        var alternate = new HashMap<>(config);
        alternate.put("io-impl", "org.apache.iceberg.aliyun.oss.OSSFileIO");
        assertThatThrownBy(() -> IcebergScopedFileIO.validate(alternate)).hasMessageContaining("only native.storage");
        alternate.remove("io-impl");
        alternate.put("type", "rest");
        assertThatThrownBy(() -> IcebergScopedFileIO.validate(alternate)).hasMessageContaining("JDBC catalog");
        // Configuration validation admits the scoped SDK metadata route, not Native execution.
        // Native execution qualification is a distinct contract outside the Iceberg factory.
        assertThatCode(() -> new IcebergConnectorFactory().validateConfiguration(config))
                .doesNotThrowAnyException();
    }

    @Test
    @Timeout(30)
    void actualPinnedIcebergOssSdkUsesV4ForFormatIo() throws Exception {
        try (var wire = new MetadataWire(); var io = IcebergScopedFileIO.create(configuration(wire.endpoint()))) {
            assertThat(io.properties()).isEmpty();
            var file = io.newInputFile(ROOT + "/index/a");
            assertThat(file.getLength()).isEqualTo(CONTENT.length);
            try (var input = file.newStream()) {
                assertThat(input.readAllBytes()).isEqualTo(CONTENT);
            }
            io.deleteFile(ROOT + "/index/a");
            assertThat(wire.requests.stream().filter(request -> "DELETE".equals(request.method())))
                    .singleElement().satisfies(request -> {
                        assertThat(request.path()).endsWith("/root/index/a");
                        assertThat(request.query()).isNull();
                    });
            assertThat(wire.requests).anySatisfy(request -> {
                assertThat(request.path()).endsWith("/root/index/a");
                assertThat(request.authorization()).startsWith("OSS4-HMAC-SHA256");
                assertThat(request.authorization()).contains(ACCESS, "cn-hangzhou");
                assertThat(request.token()).isEqualTo(TOKEN);
            });
            wire.requests.clear();
            io.deleteFiles(List.of(ROOT + "/index/a", ROOT + "/index/b"));
            assertThat(wire.requests).hasSize(2).allSatisfy(request -> {
                assertThat(request.method()).isEqualTo("DELETE");
                assertThat(request.query()).isNull();
                assertThat(request.authorization()).startsWith("OSS4-HMAC-SHA256");
            });
            assertThat(wire.requests).extracting(MetadataRequest::path)
                    .allSatisfy(path -> assertThat(path).contains("/root/index/"));
            // The shared OSS provider requires TLS. An HTTP metadata test is not qualification
            // for the new shared listing path.
            assertThatThrownBy(() -> io.listPrefix(ROOT + "/index").iterator().hasNext())
                    .hasMessageContaining("HTTPS origin");
        }
    }

    @TempDir Path directory;

    @Test
    @Timeout(90)
    void sharedOssV2ProviderListsBoundedPagesOverActualTls() throws Exception {
        try (var authority = new TestTlsAuthority(directory)) {
            var identity = authority.issue("iceberg-oss", "localhost", false);
            var serverContext = TestHttpsEndpoint.serverContext(authority.root(), identity);
            try (var wire = new MetadataWire(serverContext)) {
                var admitted = IcebergStorageProfile.from(ROOT, StorageType.OSS, configuration(wire.endpoint()));
                var route = new StorageProfile(admitted.name(), admitted.type(), admitted.bucket(), admitted.prefix(),
                        admitted.endpoint(), admitted.region(), Map.of(), admitted.options());
                var discovery = new OssObjectStoreAccessorProvider(
                        new StaticCredentialsProvider("other-fixture", "other-secret", "other-token"),
                        TestHttpsEndpoint.trustContext(authority.root()));
                var provider = discovery.openExplicitScope(admitted);
                discovery.close();
                try (var listing = new IcebergObjectListing(ROOT, route, provider)) {
                    var listed = StreamSupport.stream(listing.list(ROOT + "/index").spliterator(), false).toList();
                    assertThat(listed).extracting(org.apache.iceberg.io.FileInfo::location)
                            .containsExactly(ROOT + "/index/a", ROOT + "/index/b");
                    assertThat(wire.requests).allSatisfy(request -> {
                        assertThat(request.authorization()).startsWith("OSS4-HMAC-SHA256");
                        assertThat(request.authorization()).contains(ACCESS, "cn-hangzhou");
                        assertThat(request.token()).isEqualTo(TOKEN);
                    });
                    assertThat(wire.requests).hasSize(2);
                    assertThat(wire.requests.get(1).query()).contains("continuation-token=");
                    wire.foreign = true;
                    assertThatThrownBy(() -> listing.list(ROOT + "/index").iterator().hasNext())
                            .hasMessageContaining("outside the requested scope");
                    assertThatThrownBy(() -> listing.list(ROOT + "-sibling/index"))
                            .hasMessageContaining("outside its exact scoped warehouse");
                }
                assertThatThrownBy(() -> provider.accessor(null)).hasMessageContaining("provider is closed");
            }
        }
    }

    @Test
    void originalEncryptionBindsBothTheSelectedAndCredentialedTableRoute() {
        var config = new HashMap<>(configuration("https://fixture.example"));
        String prefix = "native.storage.oss.";
        var plain = IcebergStorageProfile.exactTableLocation(ROOT, StorageType.OSS, config);
        config.put(prefix + StorageProfile.SSE_TYPE, "AES256");
        var encrypted = IcebergStorageProfile.exactTableLocation(ROOT, StorageType.OSS, config);
        assertThat(encrypted.profile().options()).containsEntry(StorageProfile.SSE_TYPE, "AES256");
        assertThat(encrypted.revisionScopeSha256()).isNotEqualTo(plain.revisionScopeSha256());
        config.put(prefix + StorageProfile.SSE_TYPE, "KMS");
        config.put(prefix + StorageProfile.SSE_KEY, "key-a");
        var kms = IcebergStorageProfile.exactTableLocation(ROOT, StorageType.OSS, config);
        var resolved = IcebergStorageProfile.from(ROOT, StorageType.OSS, config);
        assertThat(kms.profile().credentials()).isEmpty();
        assertThat(resolved.options()).containsEntry(StorageProfile.SSE_TYPE, "KMS")
                .containsEntry(StorageProfile.SSE_KEY, "key-a");
        assertThat(new org.pangrova.filesystem.api.object.ObjectLocation(resolved, resolved.prefix())
                .revisionScopeSha256()).isEqualTo(kms.revisionScopeSha256());
        config.put(prefix + StorageProfile.SSE_KEY, "key-b");
        assertThat(IcebergStorageProfile.exactTableLocation(ROOT, StorageType.OSS, config).revisionScopeSha256())
                .isNotEqualTo(kms.revisionScopeSha256());
        config.remove(prefix + StorageProfile.SSE_TYPE);
        assertThatThrownBy(() -> IcebergStorageProfile.from(ROOT, StorageType.OSS, config))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void managedWriterRequiresTheOriginalEncryptedPrimaryBeforeOpeningOss() {
        var config = new HashMap<>(configuration("https://fixture.example"));
        config.put("type", "meta");
        config.remove("uri");
        config.put("native.storage.oss.sse-type", "KMS");
        config.put("native.storage.oss.sse-kms-key-id", "original-key");
        String root = ROOT + "/db/orders";
        String metadata = "metadata/v1.metadata.json";
        var route = IcebergStorageProfile.exactTableLocation(root, StorageType.OSS, config);
        var revision = route.exactRevision(metadata, "original-version", 8);
        var head = new ManagedInsertFactory.Metadata(root, root + "/" + metadata, 2, revision, "a".repeat(64), null);
        var opened = IcebergManagedInsert.originalLocation(config, head);
        assertThat(opened.profile().type()).isEqualTo(StorageType.OSS);
        assertThat(opened.revisionScopeSha256()).isEqualTo(route.revisionScopeSha256());
        var wrong = new ManagedInsertFactory.Metadata(root, root + "/metadata/other.metadata.json",
                2, revision, head.sha256(), null);
        assertThatThrownBy(() -> IcebergManagedInsert.originalLocation(config, wrong))
                .isInstanceOf(IllegalArgumentException.class);
        config.put("native.storage.oss.sse-kms-key-id", "replacement-key");
        assertThatThrownBy(() -> IcebergManagedInsert.originalLocation(config, head))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
        config.remove("native.storage.oss.sse-kms-key-id");
        config.remove("native.storage.oss.sse-type");
        assertThatThrownBy(() -> IcebergManagedInsert.originalLocation(config, head))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static Map<String, String> configuration(String endpoint) {
        String prefix = "native.storage.oss.";
        var config = new HashMap<String, String>();
        config.put("warehouse", ROOT);
        config.put("type", "jdbc");
        config.put("uri", "jdbc:postgresql://fixture");
        config.put(prefix + "endpoint", endpoint);
        config.put(prefix + "region", "cn-hangzhou");
        config.put(prefix + "tls-enabled", Boolean.toString(endpoint.startsWith("https:")));
        config.put(prefix + "path-style-access", "true");
        config.put(prefix + "access-key", ACCESS);
        config.put(prefix + "secret-key", "fixture-secret");
        config.put(prefix + "security-token", TOKEN);
        return Map.copyOf(config);
    }

    private record MetadataRequest(String method, String path, String query, String authorization, String token) {}

    private static final class MetadataWire implements AutoCloseable {
        private final HttpServer server;
        private final List<MetadataRequest> requests = new CopyOnWriteArrayList<>();
        private volatile boolean foreign;

        private MetadataWire() throws IOException {
            this(null);
        }

        private MetadataWire(SSLContext tls) throws IOException {
            if (tls == null) {
                server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            } else {
                var https = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
                https.setHttpsConfigurator(new HttpsConfigurator(tls));
                server = https;
            }
            server.createContext("/", this::handle);
            server.start();
        }

        private String endpoint() {
            return (server instanceof HttpsServer ? "https" : "http") + "://localhost:" + server.getAddress().getPort();
        }

        private void handle(HttpExchange exchange) throws IOException {
            try (exchange) {
                String path = exchange.getRequestURI().getPath();
                String query = exchange.getRequestURI().getQuery();
                requests.add(new MetadataRequest(exchange.getRequestMethod(), path, query,
                        exchange.getRequestHeaders().getFirst("Authorization"),
                        exchange.getRequestHeaders().getFirst("x-oss-security-token")));
                var headers = exchange.getResponseHeaders();
                headers.set("x-oss-request-id", "fixture-request");
                if ("DELETE".equals(exchange.getRequestMethod())) {
                    exchange.sendResponseHeaders(204, -1);
                    return;
                }
                if (query != null && query.contains("list-type=2")) {
                    boolean second = query.contains("continuation-token=");
                    String key = foreign ? "root/index-sibling/a" : second ? "root/index/b" : "root/index/a";
                    byte[] response = listing(key, second || foreign).getBytes(StandardCharsets.UTF_8);
                    headers.set("Content-Type", "application/xml");
                    exchange.sendResponseHeaders(200, response.length);
                    exchange.getResponseBody().write(response);
                    return;
                }
                headers.set("Content-Type", "application/octet-stream");
                headers.set("ETag", "\"0123456789abcdef0123456789abcdef\"");
                headers.set("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
                headers.set("Content-Length", Integer.toString(CONTENT.length));
                if ("HEAD".equals(exchange.getRequestMethod())) {
                    exchange.sendResponseHeaders(200, -1);
                } else if (exchange.getRequestHeaders().containsKey("Range")) {
                    headers.set("Content-Range", "bytes 0-" + (CONTENT.length - 1) + "/" + CONTENT.length);
                    exchange.sendResponseHeaders(206, CONTENT.length);
                    exchange.getResponseBody().write(CONTENT);
                } else {
                    exchange.sendResponseHeaders(200, CONTENT.length);
                    exchange.getResponseBody().write(CONTENT);
                }
            }
        }

        private static String listing(String key, boolean last) {
            return "<ListBucketResult><Name>" + BUCKET + "</Name><Prefix>root/index/</Prefix>"
                    + "<MaxKeys>1000</MaxKeys><KeyCount>1</KeyCount><IsTruncated>" + !last + "</IsTruncated>"
                    + (last ? "" : "<NextContinuationToken>next-token</NextContinuationToken>")
                    + "<Contents><Key>" + key + "</Key><LastModified>2024-01-01T00:00:00.000Z</LastModified>"
                    + "<ETag>\"0123456789abcdef0123456789abcdef\"</ETag><Size>" + CONTENT.length
                    + "</Size><StorageClass>Standard</StorageClass></Contents></ListBucketResult>";
        }

        @Override public void close() { server.stop(0); }
    }
}

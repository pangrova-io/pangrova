package org.pangrova.connector.paimon;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import javax.net.ssl.SSLContext;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.IntSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonObjectStoreCatalogTest {
    private static final String BUCKET = "fixture-bucket";
    private static final String CNAME = "paimon-oss-fixture.example.test";
    private static final String ACCESS = "fixture-access";
    private static final String SECRET = "fixture-secret";
    private static final String TOKEN = "fixture-token";
    private static final byte[] CONTENT = "metadata".getBytes(StandardCharsets.UTF_8);
    private static final byte[] LATER = "new-data".getBytes(StandardCharsets.UTF_8);
    private static final Identifier TABLE = Identifier.create("db", "events");

    @TempDir java.nio.file.Path directory;

    @Test
    void validatesOnlyEnrolledS3WithOneCompleteStorageAuthority() {
        var factory = new PaimonConnectorFactory();
        var settings = new HashMap<>(configuration("s3", "https://storage.example", StorageAddressingMode.PATH_STYLE));
        settings.put("type", "meta");
        factory.validateConfiguration(settings);
        settings.put("s3.access-key", "other");
        assertThatThrownBy(() -> factory.validateConfiguration(settings)).hasMessageContaining("native storage authority");
        settings.remove("s3.access-key");
        settings.remove("native.storage.s3.secret-key");
        assertThatThrownBy(() -> factory.validateConfiguration(settings)).isInstanceOf(IllegalArgumentException.class);
        settings.put("warehouse", "oss://fixture-bucket/root");
        // Canonical routing validates the provider-specific configuration before the public storage gate.
        assertThatThrownBy(() -> factory.validateConfiguration(settings))
                .hasMessageContaining("another provider's settings");
    }

    @Test
    void oneManagedPaimonOwnerCannotBeEnabledByAnSdkOrAlternateCatalogSetting() {
        var factory = new PaimonConnectorFactory();
        var scoped = configuration("s3", "https://storage.example", StorageAddressingMode.PATH_STYLE);
        for (var competing : List.of(Map.of("metastore", "pangrova"), Map.of("catalog-type", "meta"),
                Map.of("type", "meta", "metastore", "rest"), Map.of("type", "meta", "catalog-impl", "example.Foo"))) {
            var settings = new HashMap<>(scoped);
            settings.putAll(competing);
            assertThatThrownBy(() -> factory.validateConfiguration(settings)).hasMessageContaining("type=meta");
        }
        // External SDK catalogs keep their own independently qualified path, not a Pangrova-managed owner.
        factory.validateConfiguration(Map.of("metastore", "rest", "uri", "https://catalog.example"));
        factory.validateConfiguration(Map.of("metastore", "filesystem", "warehouse", "file:///warehouse"));
    }

    @Test
    void exactSharedRouteRejectsAlternativeConfigurationAndKeepsPublicGate() {
        for (String scheme : List.of("s3", "oss")) {
            var config = configuration(scheme, "https://storage.example", StorageAddressingMode.PATH_STYLE);
            var location = PaimonObjectStoreCatalog.route(config);
            var profile = location.profile();
            assertThat(profile.bucket()).isEqualTo(BUCKET);
            assertThat(profile.prefix()).isEqualTo("root");
            assertThat(profile.accessKeyId()).isEqualTo(ACCESS);
            assertThat(profile.secretAccessKey()).isEqualTo(SECRET);
            assertThat(profile.sessionToken()).isEqualTo(TOKEN);
            assertThat(profile.endpoint()).isEqualTo("https://storage.example");
            assertThat(profile.addressingMode()).isEqualTo(StorageAddressingMode.PATH_STYLE);
            var alternate = new HashMap<>(config);
            alternate.put(scheme.equals("s3") ? "s3.access-key" : "fs.oss.accessKeyId", "other");
            assertThatThrownBy(() -> PaimonObjectStoreCatalog.route(alternate))
                    .hasMessageContaining("native storage authority");
            var mixed = new HashMap<>(config);
            mixed.put("native.storage." + (scheme.equals("s3") ? "oss" : "s3") + ".region", "other");
            assertThatThrownBy(() -> PaimonObjectStoreCatalog.route(mixed))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new PaimonConnectorFactory().validateConfiguration(config))
                    .hasMessageContaining("not qualified");
        }
    }

    @Test
    @Timeout(30)
    void realS3ProviderMetadataSelectsAnExactVersionAndTemporaryCredentials() throws Exception {
        try (var wire = new S3MetadataWire(); var io = PaimonObjectStoreCatalog.fileIO(
                configuration("s3", wire.endpoint(), StorageAddressingMode.PATH_STYLE))) {
            var path = new Path("s3://" + BUCKET + "/root/schema");
            assertThat(io.getFileStatus(path).getLen()).isEqualTo(CONTENT.length);
            try (var input = io.newInputStream(path)) {
                assertThat(input.readAllBytes()).isEqualTo(CONTENT);
            }
            assertThat(wire.requests).isNotEmpty().allSatisfy(request -> {
                assertThat(request.path()).isEqualTo("/" + BUCKET + "/root/schema");
                assertThat(request.authorization()).startsWith("AWS4-HMAC-SHA256").contains(ACCESS);
                assertThat(request.token()).isEqualTo(TOKEN);
                if ("GET".equals(request.method())) assertThat(request.query()).contains("versionId=v1");
            });
            assertThat(wire.requests).anyMatch(request -> "GET".equals(request.method()));
            verifyReadAdmission(io, path, CONTENT, wire.requests::size);
            int readRequests = wire.requests.size();
            rejectMutations(io, "s3", path);
            assertThat(wire.requests).hasSize(readRequests);
        }
    }

    @Test
    @Timeout(60)
    void officialPaimonMetadataDiscoveryUsesV4ScopedOssPathStyle() throws Exception {
        runDiscovery(directory, StorageAddressingMode.PATH_STYLE, "localhost");
    }

    @Test
    @Timeout(90)
    void officialPaimonMetadataDiscoveryUsesV4ScopedOssCname() throws Exception {
        var hosts = directory.resolve("hosts");
        Files.writeString(hosts, "127.0.0.1 localhost " + CNAME + "\n");
        var scratch = Files.createDirectory(directory.resolve("cname-child"));
        var log = directory.resolve("cname-child.log");
        var executable = java.nio.file.Path.of(System.getProperty("java.home"), "bin", "java").toString();
        var cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var child = new ProcessBuilder(executable, "-Xmx512m", "-Djdk.net.hosts.file=" + hosts,
                "-cp", cp, PaimonObjectStoreCatalogTest.class.getName(), scratch.toString())
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertThat(child.waitFor(65, TimeUnit.SECONDS)).isTrue();
            assertThat(child.exitValue()).as("CNAME fixture child: %s", Files.readString(log)).isZero();
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                child.waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    /** Resolve only the fixture DNS name inside the isolated child, with normal certificate verification. */
    public static void main(String[] args) throws Exception {
        runDiscovery(java.nio.file.Path.of(args[0]), StorageAddressingMode.CNAME, CNAME);
    }

    private static void runDiscovery(java.nio.file.Path directory, StorageAddressingMode mode, String host)
            throws Exception {
        var source = createOfficialMetadata(directory);
        var scratch = Files.createDirectory(directory.resolve(mode.literal()));
        try (var ca = new TestTlsAuthority(scratch);
                var wire = OssVersionedObjectFixture.metadataDiscovery(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("paimon-metadata", host, false)), PaimonObjectStoreCatalogTest::checksum)) {
            String endpoint = "https://" + host + ":" + URI.create(wire.endpoint()).getPort();
            verifyOfficialMetadata(source, wire, TestHttpsEndpoint.trustContext(ca.root()), mode, endpoint);
        }
    }

    private static long checksum(byte[] bytes) {
        var crc = new CRC64();
        crc.update(bytes, 0, bytes.length);
        return crc.getValue();
    }

    private static java.nio.file.Path createOfficialMetadata(java.nio.file.Path directory) throws Exception {
        var root = Files.createDirectory(directory.resolve("sdk-local"));
        var options = new Options();
        options.setString("warehouse", root.toString());
        options.setString("metastore", "filesystem");
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("label", DataTypes.STRING()).build(), false);
        }
        return root;
    }

    private static void verifyOfficialMetadata(java.nio.file.Path source, OssVersionedObjectFixture wire,
            SSLContext tls, StorageAddressingMode mode, String endpoint) throws Exception {
        var config = configuration("oss", endpoint, mode);
        var location = PaimonObjectStoreCatalog.route(config);
        Function<StorageProfile, ObjectStoreAccessorProvider> providers = profile -> {
            assertThat(profile).isEqualTo(location.profile());
            // Deliberately different fallback credentials: the explicit profile must be used.
            return new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("unused", "unused"), tls);
        };
        try (var writer = providers.apply(location.profile())) {
            var accessor = writer.accessor(location.profile());
            try (var files = Files.walk(source)) {
                for (var file : files.filter(Files::isRegularFile).toList()) {
                    String path = source.relativize(file).toString();
                    try (var input = Files.newInputStream(file)) {
                        accessor.putReservedRevision(location, path, input, Files.size(file), null);
                    }
                }
            }
            var original = writeProbe(writer, location, CONTENT);
            wire.clearRequests();
            var stored = wire.currentObjects();
            try (var catalog = PaimonObjectStoreCatalog.create(config, providers)) {
                assertThat(catalog.warehouse()).isEqualTo(config.get("warehouse"));
                assertThat(catalog.listDatabases()).containsExactly("db");
                assertThat(catalog.listTables("db")).containsExactly("events");
                assertThat(catalog.getTable(TABLE).rowType().getFields())
                        .extracting(field -> field.name()).containsExactly("id", "label");
                assertThatThrownBy(() -> catalog.createDatabase("blocked", false))
                        .hasStackTraceContaining("Object directory creation is unqualified");
                assertThatThrownBy(() -> catalog.createTable(Identifier.create("db", "blocked"),
                        Schema.newBuilder().column("id", DataTypes.BIGINT()).build(), false))
                        .isInstanceOf(RuntimeException.class);
            }
            assertThat(wire.currentObjects()).containsExactlyInAnyOrderElementsOf(stored);
            assertReadWire(wire, mode);
            assertThat(wire.requests()).anyMatch(request -> request.query() != null
                    && request.query().contains("list-type=2"));
            assertThat(wire.requests()).anyMatch(request -> request.method().equals("GET")
                    && request.path().endsWith("/db.db/events/schema/schema-0")
                    && request.query().startsWith("versionId="));
            verifyExactProbes(config, providers, writer, location, original, wire, mode);
        }
    }

    private static void verifyExactProbes(Map<String, String> config,
            Function<StorageProfile, ObjectStoreAccessorProvider> providers, ObjectStoreAccessorProvider writer,
            ObjectLocation location, ExactObjectRevision original, OssVersionedObjectFixture wire,
            StorageAddressingMode mode) throws Exception {
        var path = new Path(config.get("warehouse") + "/probe");
        try (var io = PaimonObjectStoreCatalog.fileIO(config, providers)) {
            wire.clearRequests();
            try (var input = io.newInputStream(path)) {
                var newer = writeProbe(writer, location, LATER);
                assertThat(newer.versionId()).isNotEqualTo(original.versionId());
                wire.clearRequests();
                assertThat(input.readAllBytes()).containsExactly(CONTENT);
                assertThat(wire.requests()).allSatisfy(request ->
                        assertThat(request.query()).isEqualTo("versionId=" + original.versionId()));
            }
            try (var input = io.newInputStream(path)) {
                assertThat(input.readAllBytes()).containsExactly(LATER);
            }
            if (mode == StorageAddressingMode.PATH_STYLE) {
                verifyReadAdmission(io, path, LATER, () -> wire.requests().size());
            }
            int reads = wire.requests().size();
            rejectMutations(io, "oss", path);
            assertThat(wire.requests()).hasSize(reads);
            assertReadWire(wire, mode);
        }
    }

    /** Holds ordinary exact streams while a metadata status call uses the remaining provider capacity. */
    private static void verifyReadAdmission(FileIO io, Path path, byte[] content, IntSupplier requestCount)
            throws IOException {
        var reads = new ArrayList<SeekableInputStream>();
        try {
            for (int i = 0; i < PaimonSharedObjectFileIO.MAX_READ_STREAMS; i++) {
                var input = io.newInputStream(path);
                reads.add(input);
                assertThat(input.read()).isEqualTo(Byte.toUnsignedInt(content[0]));
            }
            int admittedRequests = requestCount.getAsInt();
            assertThatThrownBy(() -> io.newInputStream(path)).hasMessageContaining("read stream limit");
            assertThat(requestCount.getAsInt()).isEqualTo(admittedRequests);
            assertThat(io.getFileStatus(path).getLen()).isEqualTo(content.length);
            reads.remove(reads.size() - 1).close();
            try (var next = io.newInputStream(path)) {
                assertThat(next.readAllBytes()).containsExactly(content);
            }
        } finally {
            for (var input : reads) input.close();
        }
    }

    private static ExactObjectRevision writeProbe(ObjectStoreAccessorProvider writer, ObjectLocation location,
            byte[] bytes) throws IOException {
        return writer.accessor(location.profile()).putReservedRevision(location, "probe",
                new ByteArrayInputStream(bytes), bytes.length, null);
    }

    private static void assertReadWire(OssVersionedObjectFixture wire, StorageAddressingMode mode) {
        String prefix = mode == StorageAddressingMode.PATH_STYLE ? "/" + BUCKET : "";
        assertThat(wire.requests()).isNotEmpty().allSatisfy(request -> {
            assertThat(request.method()).isIn("HEAD", "GET");
            assertThat(request.authorization()).startsWith("OSS4-HMAC-SHA256").contains(ACCESS, "cn-hangzhou");
            assertThat(request.token()).isEqualTo(TOKEN);
            if (request.method().equals("HEAD") || request.query().startsWith("versionId=")) {
                assertThat(request.path()).startsWith(prefix + "/root/");
            }
            if (request.method().equals("GET") && request.query().startsWith("versionId=")) {
                assertThat(request.bytes()).isBetween(1, 8 * 1024 * 1024);
            }
        });
    }

    private static void rejectMutations(FileIO io, String scheme, Path path) {
        assertThatThrownBy(() -> io.newOutputStream(path, false)).hasMessageContaining("read-only");
        assertThatThrownBy(() -> io.newOutputStream(path, true)).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> io.tryToWriteAtomic(path, "other")).hasMessageContaining("read-only");
        assertThatThrownBy(() -> io.delete(path, false)).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> io.rename(path, path)).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> io.mkdirs(path)).isInstanceOf(UnsupportedOperationException.class);
        for (String foreign : List.of("s3://other/root/x", "oss://other/root/x",
                scheme + "://" + BUCKET + "/root-other/x", "file:///tmp/x")) {
            assertThatThrownBy(() -> io.exists(new Path(foreign))).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> io.setRuntimeContext(Map.of("token", "override")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static Map<String, String> configuration(String scheme, String endpoint, StorageAddressingMode mode) {
        var config = new HashMap<String, String>();
        var prefix = "native.storage." + scheme + ".";
        config.put("warehouse", scheme + "://" + BUCKET + "/root");
        config.put(prefix + "endpoint", endpoint);
        config.put(prefix + "region", scheme.equals("s3") ? "us-east-1" : "cn-hangzhou");
        config.put(prefix + "tls-enabled", Boolean.toString(endpoint.startsWith("https:")));
        config.put(prefix + "path-style-access", Boolean.toString(mode.pathStyle()));
        if (mode == StorageAddressingMode.CNAME) config.put(prefix + "addressing-mode", mode.literal());
        config.put(prefix + "access-key", ACCESS);
        config.put(prefix + "secret-key", SECRET);
        config.put(prefix + "security-token", TOKEN);
        return Map.copyOf(config);
    }

    private record MetadataRequest(String method, String path, String query, String authorization, String token) {}

    /** Hosted S3 SDK read proof, using an ordinary bounded versioned HTTP fixture. */
    private static final class S3MetadataWire implements AutoCloseable {
        private final HttpServer server;
        private final List<MetadataRequest> requests = new CopyOnWriteArrayList<>();

        private S3MetadataWire() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", this::handle);
            server.start();
        }

        private String endpoint() {
            return "http://127.0.0.1:" + server.getAddress().getPort();
        }

        private void handle(HttpExchange exchange) throws IOException {
            try (exchange) {
                var method = exchange.getRequestMethod();
                var path = exchange.getRequestURI().getPath();
                var query = exchange.getRequestURI().getQuery();
                requests.add(new MetadataRequest(method, path, query,
                        exchange.getRequestHeaders().getFirst("Authorization"),
                        exchange.getRequestHeaders().getFirst("x-amz-security-token")));
                var headers = exchange.getResponseHeaders();
                headers.set("x-amz-version-id", "v1");
                headers.set("Content-Type", "application/octet-stream");
                headers.set("ETag", "\"metadata\"");
                headers.set("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
                if ("HEAD".equals(method)) {
                    headers.set("Content-Length", Integer.toString(CONTENT.length));
                    exchange.sendResponseHeaders(200, -1);
                } else if ("GET".equals(method) && query != null && query.contains("versionId=v1")
                        && path.endsWith("/root/schema") && exchange.getRequestHeaders().containsKey("Range")) {
                    headers.set("Content-Range", "bytes 0-" + (CONTENT.length - 1) + "/" + CONTENT.length);
                    exchange.sendResponseHeaders(206, CONTENT.length);
                    exchange.getResponseBody().write(CONTENT);
                } else {
                    exchange.sendResponseHeaders(400, -1);
                }
            }
        }

        @Override public void close() { server.stop(0); }
    }
}

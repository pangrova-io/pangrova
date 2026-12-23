package org.pangrova.worker.file;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import jakarta.ws.rs.core.StreamingOutput;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.FileAccessSignature;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.file.access.FileGrantAudit;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.file.api.access.FileAccessGrant;
import org.pangrova.file.api.access.FileStorageRoute;
import org.pangrova.file.api.authority.FileSpaceAuthority;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.profile.StorageProfileRevision;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.file.api.space.FileSpaceLookup;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.security.api.authorization.FileSpaceAccessControl;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Canonical route survives actual Coordinator issuance and Worker verification, including mixed-release readers. */
class FileSpaceStorageRouteTest {
    private static final String HOST = "oss-file.example.test";
    static final String SECRET = "file-route-test";
    private static final String PROFILE_ID = "00000000-0000-0000-0000-000000000001";
    private static final UUID SPACE_ID = UUID.fromString("00000000-0000-0000-0000-000000000002");
    static final long NOW = 1_000L;
    private static final long EXPIRY = NOW + Duration.ofMinutes(5).toMillis();
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(),
            Map.of("tenant_id", "tenant-a"), Instant.EPOCH);
    private static final String TAG = "\"cname-content-tag\"";
    private static final String VERSION = "cname-version";
    private static final byte[] CONTENT = "0123456789".getBytes(StandardCharsets.US_ASCII);

    @TempDir
    Path directory;

    @Test
    void pathStyleAndVirtualHostedKeepExactHistoricalSignedBytes() throws Exception {
        var mapper = JsonMapperFactory.create();
        for (boolean pathStyle : new boolean[] {true, false}) {
            var mode = StorageAddressingMode.legacy(pathStyle);
            var profile = profile("https://oss.example.test",
                    Map.of("path-style-access", Boolean.toString(pathStyle),
                            StorageAddressingMode.OPTION, mode.literal()));
            FileAccessGrant grant = issue(profile, FileSpaceType.STAGE, "read");
            var old = new LegacyDescriptor("files", StorageType.OSS, "test-bucket", "files",
                    "https://oss.example.test", "cn-hangzhou", pathStyle, "files", "data.bin",
                    "read", EXPIRY, SPACE_ID.toString(), "alice", "tenant-a", PROFILE_ID, 1);
            byte[] expected = mapper.writeValueAsBytes(old);
            assertThat(grant.descriptor()).isEqualTo(Base64.getUrlEncoder().withoutPadding()
                    .encodeToString(expected));
            assertThat(grant.signature()).isEqualTo(FileAccessSignature.sign(SECRET, grant.descriptor()));
            var decoded = mapper.readValue(expected, FileAccessDescriptor.class);
            assertThat(decoded.route()).isNull();
            assertThat(decoded.profile().addressingMode()).isEqualTo(mode);
            assertThat(mapper.writeValueAsBytes(decoded)).isEqualTo(expected);
        }
    }

    @Test
    void explicitRoutesHaveOneCanonicalInterpretation() {
        var route = new FileStorageRoute("https://oss.example.test", StorageAddressingMode.CNAME.literal());
        assertThatThrownBy(() -> new FileStorageRoute("https://oss.example.test", "future-mode"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new FileStorageRoute("http://oss.example.test", "cname"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> route.requireCompatible(StorageType.S3, "", false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> route.requireCompatible(StorageType.OSS, "", true))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> route.requireCompatible(StorageType.OSS, "https://oss.example.test", false))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void cnameStageAndVolumeUseActualSdkAndVerifiedTls() throws Exception {
        Path hosts = directory.resolve("hosts");
        Files.writeString(hosts, "127.0.0.1 localhost " + HOST + "\n");
        Path output = directory.resolve("child.log");
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var child = new ProcessBuilder(java, "-Xmx128m", "-Djdk.net.hosts.file=" + hosts,
                "-cp", cp, FileSpaceStorageRouteTest.class.getName(), directory.toString())
                .redirectErrorStream(true).redirectOutput(output.toFile()).start();
        try {
            assertThat(child.waitFor(45, TimeUnit.SECONDS)).isTrue();
            assertThat(child.exitValue()).as("CNAME child result: %s", Files.readString(output)).isZero();
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                child.waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    /** Runs only in the isolated DNS fixture process; the system's DNS and TLS policies are unchanged. */
    public static void main(String[] args) throws Exception {
        try (var fixture = new CnameFixture(Path.of(args[0]))) {
            var profile = profile(fixture.endpoint(), Map.of("path-style-access", "false",
                    StorageAddressingMode.OPTION, "cname"));
            var mapper = JsonMapperFactory.create();
            FileAccessGrant upload = issue(profile, FileSpaceType.STAGE, "write");
            FileAccessGrant head = issue(profile, FileSpaceType.STAGE, "head");
            FileAccessGrant read = issue(profile, FileSpaceType.VOLUME, "read");

            // The historical JSON reader retained only the old endpoint and flag.
            // Its actual provider must reject this intentionally unavailable legacy route before I/O.
            var legacy = mapper.readValue(Base64.getUrlDecoder().decode(head.descriptor()), LegacyDescriptor.class);
            assertThat(legacy.endpoint()).isEmpty();
            try (var oldProvider = fixture.provider()) {
                assertThatThrownBy(() -> oldProvider.accessor(legacy.profile()))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("HTTPS origin");
            }
            assertThat(fixture.requests).hasValue(0);

            try (var worker = new FileSpaceFileResource(new ObjectStoreAccessorFactory(List.of(fixture.provider())),
                    SECRET, mapper, () -> NOW, event -> {})) {
                var descriptor = worker.verified(read.descriptor(), read.signature());
                assertThat(descriptor.profile().addressingMode()).isEqualTo(StorageAddressingMode.CNAME);
                assertThat(descriptor.profile().endpoint()).isEqualTo(fixture.endpoint());
                assertThat(descriptor.profile().credentials()).isEmpty();
                // The declared query and HTTP framing must agree before opening the
                // actual pinned TLS SDK provider. Otherwise an object prefix can commit.
                assertThatThrownBy(() -> worker.put(upload.descriptor(), upload.signature(),
                        1L, 2L, "application/octet-stream", new ByteArrayInputStream(new byte[]{1, 2})))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThat(fixture.requests).hasValue(0);
                var written = worker.put(upload.descriptor(), upload.signature(),
                        (long) CONTENT.length, null, "application/octet-stream", new ByteArrayInputStream(CONTENT));
                assertThat(written.immutableVersionId()).isEqualTo(VERSION);
                assertThat(worker.head(head.descriptor(), head.signature()).size()).isEqualTo(CONTENT.length);
                try (var response = worker.get(read.descriptor(), read.signature(), null, null,
                        VERSION, "bytes=2-4", TAG, TAG)) {
                    assertThat(response.getStatus()).isEqualTo(206);
                    assertThat(response.getHeaderString("Content-Range")).isEqualTo("bytes 2-4/10");
                    assertThat(response.getHeaderString("ETag")).isEqualTo(TAG);
                    var bytes = new ByteArrayOutputStream();
                    ((StreamingOutput) response.getEntity()).write(bytes);
                    assertThat(bytes.toByteArray()).containsExactly('2', '3', '4');
                }
            }
            assertThat(fixture.versioning).hasValue(1);
            assertThat(fixture.puts).hasValue(1);
            assertThat(fixture.heads).hasValue(3);
            assertThat(fixture.gets).hasValue(1);
            assertThat(fixture.requests).hasValue(6);
            try (var worker = new FileSpaceFileResource(new ObjectStoreAccessorFactory(List.of(fixture.provider())),
                    SECRET, mapper, () -> NOW, event -> {})) {
                int priorRequests = fixture.requests.get();
                assertThatThrownBy(() -> worker.put(upload.descriptor(), upload.signature(),
                        0L, null, "application/octet-stream", new ByteArrayInputStream(new byte[]{1})))
                        .isInstanceOf(IOException.class);
                assertThat(fixture.requests).hasValue(priorRequests);
                // An actual SDK may have started provider I/O; never report it as
                // committed when the final declared bytes did not reach that provider.
                assertThatThrownBy(() -> worker.put(upload.descriptor(), upload.signature(),
                        2L, null, "application/octet-stream", new ByteArrayInputStream(new byte[]{7, 8, 9})))
                        .isInstanceOfAny(IOException.class, RuntimeException.class);
                assertThat(fixture.content).containsExactly(CONTENT);
            }
        }
    }

    static FileAccessGrant issue(StorageProfile profile, FileSpaceType type, String operation) {
        return issue(profile, type, operation, NOW);
    }

    static FileAccessGrant issue(StorageProfile profile, FileSpaceType type, String operation, long now) {
        return issue(profile, type, operation, now, "oss://test-bucket/files");
    }

    static FileAccessGrant issue(StorageProfile profile, FileSpaceType type, String operation, long now,
            String storageLocation) {
        var space = new FileSpace(SPACE_ID, type, "media", "raw", "landing", true,
                profile.name(), storageLocation, "", false, "", "alice", Instant.EPOCH, Instant.EPOCH);
        FileSpaceLookup spaces = new FileSpaceLookup() {
            @Override public Optional<FileSpace> find(UUID id) {
                return SPACE_ID.equals(id) ? Optional.of(space) : Optional.empty();
            }
            @Override public Optional<FileSpace> find(FileSpaceType requested, String catalog, String schema,
                    String name) {
                return type == requested && "media".equals(catalog) && "raw".equals(schema) && "landing".equals(name)
                        ? Optional.of(space) : Optional.empty();
            }
        };
        FileSpaceAuthority authority = new FileSpaceAuthority() {
            @Override public <T> T read(Supplier<T> operation) { return operation.get(); }
            @Override public UserIdentity resolve(UserIdentity authenticated, FileSpace namespace) {
                return USER.equals(authenticated) && space.equals(namespace) ? USER : null;
            }
        };
        FileSpaceAccessControl access = new FileSpaceAccessControl() {
            @Override public void checkCanUseStage(UserIdentity user, String catalog, String schema, String name) {}
            @Override public void checkCanReadStage(UserIdentity user, String catalog, String schema, String name) {}
            @Override public void checkCanWriteStage(UserIdentity user, String catalog, String schema, String name) {}
            @Override public void checkCanReadVolume(UserIdentity user, String catalog, String schema, String name) {}
        };
        var context = new FileSpaceAccessService.FileSpaceAccessContext("", Duration.ofMinutes(5), () -> now,
                () -> List.of("http://worker.test"), new FileGrantAudit(event -> {}), SECRET, authority);
        var service = new FileSpaceAccessService(spaces, name -> name.equals(profile.name())
                ? Optional.of(new StorageProfileRevision(profile, PROFILE_ID, 1)) : Optional.empty(), access, context);
        return service.grant(USER, type == FileSpaceType.STAGE ? "stage" : "volume",
                "media", "raw", "landing", "data.bin", operation);
    }

    private static StorageProfile profile(String endpoint, Map<String, String> options) {
        return new StorageProfile("files", StorageType.OSS, "test-bucket", "files", endpoint, "cn-hangzhou",
                Map.of(), options);
    }

    /** Historical signed JSON contract, including its original field declaration order. */
    private record LegacyDescriptor(String profileName, StorageType type, String bucket, String prefix,
            String endpoint, String region, boolean pathStyleAccess, String baseKey, String path, String operation,
            long expiresAtEpochMillis, String spaceId, String subject, String tenantId, String profileIncarnationId,
            long profileRevision) {
        StorageProfile profile() {
            return new StorageProfile(profileName, type, bucket, prefix, endpoint, region, Map.of(),
                    Map.of("path-style-access", Boolean.toString(pathStyleAccess)));
        }
    }

    static final class CnameFixture implements AutoCloseable {
        private final TestTlsAuthority authority;
        private final HttpsServer server;
        final AtomicInteger requests = new AtomicInteger();
        final AtomicInteger versioning = new AtomicInteger();
        final AtomicInteger puts = new AtomicInteger();
        final AtomicInteger heads = new AtomicInteger();
        final AtomicInteger gets = new AtomicInteger();
        private volatile byte[] content;

        CnameFixture(Path directory) throws Exception {
            authority = new TestTlsAuthority(directory);
            HttpsServer opened = null;
            try {
                var identity = authority.issue("oss", HOST, false);
                opened = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
                opened.setHttpsConfigurator(new HttpsConfigurator(
                        TestHttpsEndpoint.serverContext(authority.root(), identity)));
                opened.createContext("/", this::serve);
                opened.start();
                server = opened;
            } catch (Exception | Error failure) {
                if (opened != null) opened.stop(0);
                try {
                    authority.close();
                } catch (IOException cleanup) {
                    if (failure != cleanup) failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        String endpoint() { return "https://" + HOST + ":" + server.getAddress().getPort(); }

        OssObjectStoreAccessorProvider provider() throws Exception {
            return new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("test-id", "test-secret"),
                    TestHttpsEndpoint.trustContext(authority.root()));
        }

        private void serve(HttpExchange exchange) throws IOException {
            try (exchange) {
                requests.incrementAndGet();
                if (!validOrigin(exchange)) {
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                String path = exchange.getRequestURI().getRawPath();
                String query = exchange.getRequestURI().getRawQuery();
                if ("/".equals(path) && query != null && query.startsWith("versioning")) {
                    bucketVersioning(exchange);
                } else if (!"/files/data.bin".equals(path)) {
                    exchange.sendResponseHeaders(400, -1);
                } else if ("PUT".equals(exchange.getRequestMethod()) && query == null) {
                    putObject(exchange);
                } else {
                    readObject(exchange, query);
                }
            }
        }

        private boolean validOrigin(HttpExchange exchange) {
            String host = exchange.getRequestHeaders().getFirst("Host");
            String authorization = exchange.getRequestHeaders().getFirst("Authorization");
            return endpoint().substring("https://".length()).equals(host)
                    && authorization != null && authorization.startsWith("OSS4-HMAC-SHA256");
        }

        private void bucketVersioning(HttpExchange exchange) throws IOException {
            versioning.incrementAndGet();
            byte[] xml = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
                    .getBytes(StandardCharsets.US_ASCII);
            exchange.getResponseHeaders().set("Content-Type", "application/xml");
            exchange.sendResponseHeaders(200, xml.length);
            exchange.getResponseBody().write(xml);
        }

        private void putObject(HttpExchange exchange) throws IOException {
            puts.incrementAndGet();
            if (!"AES256".equals(exchange.getRequestHeaders().getFirst("x-oss-server-side-encryption"))) {
                exchange.sendResponseHeaders(400, -1);
                return;
            }
            content = exchange.getRequestBody().readAllBytes();
            var crc = new CRC64();
            crc.update(content, 0, content.length);
            exchange.getResponseHeaders().set("x-oss-hash-crc64ecma", Long.toUnsignedString(crc.getValue()));
            exchange.getResponseHeaders().set("x-oss-server-side-encryption", "AES256");
            exchange.getResponseHeaders().set("x-oss-version-id", VERSION);
            exchange.getResponseHeaders().set("ETag", TAG);
            exchange.sendResponseHeaders(200, -1);
        }

        private void readObject(HttpExchange exchange, String query) throws IOException {
            if (content == null || query != null && !("versionId=" + VERSION).equals(query)) {
                exchange.sendResponseHeaders(404, -1);
                return;
            }
            if ("HEAD".equals(exchange.getRequestMethod())) {
                heads.incrementAndGet();
                metadata(exchange, content.length);
                exchange.sendResponseHeaders(200, -1);
                return;
            }
            if (!"GET".equals(exchange.getRequestMethod()) || query == null
                    || !"standard".equals(exchange.getRequestHeaders().getFirst("x-oss-range-behavior"))
                    || !"bytes=2-4".equals(exchange.getRequestHeaders().getFirst("Range"))) {
                exchange.sendResponseHeaders(400, -1);
                return;
            }
            gets.incrementAndGet();
            byte[] slice = Arrays.copyOfRange(content, 2, 5);
            metadata(exchange, slice.length);
            exchange.getResponseHeaders().set("Content-Range", "bytes 2-4/" + content.length);
            exchange.sendResponseHeaders(206, slice.length);
            exchange.getResponseBody().write(slice);
        }

        private static void metadata(HttpExchange exchange, int length) {
            var headers = exchange.getResponseHeaders();
            headers.set("Content-Length", Integer.toString(length));
            headers.set("Content-Type", "application/octet-stream");
            headers.set("Last-Modified", "Mon, 30 Nov 2026 00:00:00 GMT");
            headers.set("ETag", TAG);
            headers.set("x-oss-server-side-encryption", "AES256");
            headers.set("x-oss-version-id", VERSION);
        }

        @Override public void close() throws IOException {
            server.stop(0);
            authority.close();
        }
    }
}

package org.pangrova.testing.integration.e2e.file;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ProxySelector;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.sql.DataSource;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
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
import org.pangrova.common.enums.StorageType;
import org.pangrova.file.access.FileGrantAudit;
import org.pangrova.file.access.FileSpaceAccessService;
import org.pangrova.file.api.directory.FileDirectoryReference;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.file.api.space.FileSpaceDefinition;
import org.pangrova.file.directory.StageDirectoryRefreshService;
import org.pangrova.file.worker.WorkerFileClient;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.persistence.file.postgresql.directory.JdbcFileDirectoryIndex;
import org.pangrova.persistence.file.postgresql.profile.JdbcStorageProfileRegistry;
import org.pangrova.persistence.file.postgresql.space.JdbcFileSpaceAuthority;
import org.pangrova.persistence.file.postgresql.space.JdbcFileSpaceRegistry;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.security.api.authorization.FileSpaceAccessControl;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;
import org.pangrova.worker.file.FileSpaceFileResource;
import org.pangrova.worker.file.JdbcFileDirectoryPageSource;
import org.pangrova.worker.file.ObjectStoreAccessorFactory;
import org.pangrova.worker.http.endpoint.InternalAuthFilter;
import org.pangrova.worker.http.endpoint.WorkerExceptionMapper;

import static org.assertj.core.api.Assertions.assertThat;

/** A real SDK, Worker HTTP, Coordinator issuer/refresh and PostgreSQL publication over an isolated OSS TLS fixture. */
@E2ETest
class OssStageDirectoryRefreshIntegrationTest {
    private static final String SECRET = "directory-refresh-integration";
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of("tenant_id", "tenant-a"),
            Instant.EPOCH);

    @TempDir Path directory;

    @Test
    void listsEveryOpaquePageAndPublishesFullThenScopedDirectoryGenerations() throws Exception {
        verify(MigratedPostgres.create(), directory);
    }

    static void verify(DataSource source, Path directory) throws Exception {
        var registry = new JdbcFileSpaceRegistry(source);
        var profiles = new JdbcStorageProfileRegistry(source);
        var tenants = new JdbcTenantStore(source);
        tenants.createTenant(new Tenant("tenant-a", "Directory tenant", TenantStatus.ACTIVE,
                new ResourceQuota(0, 0, 0, 0, 0, 0, 0, 0), List.of(), List.of(), "", Map.of(), Instant.EPOCH,
                "fixture"));
        tenants.addUserToTenant("tenant-a", USER.principal(), TenantRole.MEMBER);
        var authority = new JdbcFileSpaceAuthority(source, tenants);
        var authorization = new FileSpaceAccessControl() {
            @Override public void checkCanManageStage(UserIdentity user, String catalog, String schema, String name) {}
            @Override public void checkCanReadStage(UserIdentity user, String catalog, String schema, String name) {}
            @Override public void checkCanUseStage(UserIdentity user, String catalog, String schema, String name) {}
        };
        var index = new JdbcFileDirectoryIndex(source);
        try (var tls = new TestTlsAuthority(directory);
                var oss = new PagedOssDirectory(tls);
                var resource = new FileSpaceFileResource(new ObjectStoreAccessorFactory(List.of(
                        new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("test-id", "test-secret"),
                                TestHttpsEndpoint.trustContext(tls.root())))), SECRET, event -> {})) {
            profiles.createIfAbsent(new StorageProfile("files", StorageType.OSS, "test-bucket", "files",
                    oss.endpoint(), "cn-hangzhou", Map.of(), Map.of("path-style-access", "true")));
            var stage = registry.create(new FileSpaceDefinition(FileSpaceType.STAGE, "media", "raw", "landing",
                    true, "files", "oss://test-bucket/files", true, "", USER.principal()), false);
            Server worker = server(resource);
            try {
                worker.start();
                String endpoint = "http://127.0.0.1:" + EmbeddedHttpServerFactory.getPort(worker);
                var access = new FileSpaceAccessService(registry, profiles, authorization,
                        FileSpaceAccessService.FileSpaceAccessContext.of("", () -> List.of(endpoint),
                                new FileGrantAudit(event -> {}), SECRET, authority));
                var client = new WorkerFileClient(HttpClient.newBuilder().proxy(ProxySelector.of(null))
                        .connectTimeout(Duration.ofSeconds(10)).build(), SECRET);
                var refresh = new StageDirectoryRefreshService(index, access, client, authorization);

                oss.replace(List.of(new ObjectEntry("files/images/", 0), new ObjectEntry("files/images/a.jpg", 11),
                        new ObjectEntry("files/images/b.jpg", 19), new ObjectEntry("files/root.txt", 5)));
                assertThat(refresh.refresh(USER, stage, "")).isEqualTo(3);
                var original = index.reference(stage);
                assertThat(oss.requests).containsExactly(new PageRequest("files/", null),
                        new PageRequest("files/", cursor(1)), new PageRequest("files/", cursor(2)),
                        new PageRequest("files/", cursor(3)));
                List<FileStat> first = index.page(stage, null, 1000);
                assertThat(first).extracting(FileStat::path)
                        .containsExactly("images/a.jpg", "images/b.jpg", "root.txt");
                assertThat(first).extracting(FileStat::size).containsExactly(11L, 19L, 5L);
                assertThat(first).allSatisfy(file -> assertThat(file.immutableVersionId()).isNull());

                try (var retained = JdbcFileDirectoryPageSource.open(source, original, 1,
                        Instant.now().plusSeconds(30))) {
                    assertThat(retained.nextPage()).containsExactly(first.get(0));
                    oss.requests.clear();
                    oss.replace(List.of(new ObjectEntry("files/images/", 0), new ObjectEntry("files/images/c.jpg", 23),
                            new ObjectEntry("files/root.txt", 5), new ObjectEntry("files/videos/clip.bin", 99)));
                    assertThat(refresh.refresh(USER, stage, "images")).isEqualTo(1);
                    assertThat(oss.requests).containsExactly(new PageRequest("files/images/", null),
                            new PageRequest("files/images/", cursor(1)));
                    var revised = index.reference(stage);
                    assertThat(revised.generationId()).isNotEqualTo(original.generationId());
                    assertThat(retained.nextPage()).containsExactly(first.get(1));
                    assertThat(retained.nextPage()).containsExactly(first.get(2));
                    assertThat(retained.nextPage()).isEmpty();

                    var latest = index.page(stage, null, 1000);
                    assertThat(latest).extracting(FileStat::path).containsExactly("images/c.jpg", "root.txt");
                    assertThat(latest).extracting(FileStat::size).containsExactly(23L, 5L);
                    verifyReopened(source, revised, latest);
                }
            } finally {
                worker.stop();
            }
        }
    }

    private static void verifyReopened(DataSource source, FileDirectoryReference reference,
            List<FileStat> expected) {
        try (var reopened = JdbcFileDirectoryPageSource.open(source, reference, 1,
                Instant.now().plusSeconds(30))) {
            for (FileStat file : expected) {
                assertThat(reopened.nextPage()).containsExactly(file);
            }
            assertThat(reopened.nextPage()).isEmpty();
        }
    }

    private static Server server(FileSpaceFileResource resource) {
        var handler = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
        handler.setContextPath("/");
        var config = new ResourceConfig().register(resource).register(new InternalAuthFilter(SECRET))
                .register(WorkerExceptionMapper.class).register(JacksonFeature.class);
        handler.addServlet(new ServletHolder(new ServletContainer(config)), "/*");
        return EmbeddedHttpServerFactory.create(new InetSocketAddress("127.0.0.1", 0), handler, 16);
    }

    private static String cursor(int next) {
        return "page+" + next + "/=";
    }

    private record ObjectEntry(String key, int bytes) {}

    private record PageRequest(String prefix, String token) {}

    /** Ordinary positive listing protocol fixture, one provider entry per page, including directory markers. */
    private static final class PagedOssDirectory implements AutoCloseable {
        private final HttpsServer server;
        private final List<PageRequest> requests = new CopyOnWriteArrayList<>();
        private volatile List<ObjectEntry> objects = List.of();

        PagedOssDirectory(TestTlsAuthority tls) throws Exception {
            var identity = tls.issue("oss", "localhost", false);
            server = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
            server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(tls.root(), identity)));
            server.createContext("/", this::list);
            server.start();
        }

        String endpoint() {
            return "https://localhost:" + server.getAddress().getPort();
        }

        void replace(List<ObjectEntry> next) {
            objects = List.copyOf(next);
        }

        private void list(HttpExchange exchange) throws IOException {
            try (exchange) {
                var query = parameters(exchange.getRequestURI().getRawQuery());
                if (!"GET".equals(exchange.getRequestMethod()) || !"2".equals(query.get("list-type"))
                        || !"/test-bucket/".equals(exchange.getRequestURI().getPath())
                        || !"1000".equals(query.get("max-keys"))) {
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                String prefix = query.get("prefix");
                String token = query.get("continuation-token");
                requests.add(new PageRequest(prefix, token));
                var matching = objects.stream().filter(object -> object.key().startsWith(prefix))
                        .sorted(Comparator.comparing(ObjectEntry::key)).toList();
                int offset = 0;
                while (token != null && offset < matching.size() && !cursor(offset).equals(token)) offset++;
                if (offset >= matching.size()) {
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                var object = matching.get(offset);
                boolean more = offset + 1 < matching.size();
                // All fixture keys and tokens are static ordinary ASCII data.
                String xml = "<ListBucketResult><IsTruncated>" + more + "</IsTruncated>"
                        + (more ? "<NextContinuationToken>" + cursor(offset + 1) + "</NextContinuationToken>" : "")
                        + "<Contents><Key>" + object.key() + "</Key><LastModified>2026-11-30T00:00:00.000Z"
                        + "</LastModified><ETag>&quot;item-tag&quot;</ETag><Size>" + object.bytes()
                        + "</Size></Contents></ListBucketResult>";
                byte[] bytes = xml.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/xml");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        }

        private static Map<String, String> parameters(String query) {
            var result = new HashMap<String, String>();
            if (query != null) {
                for (String pair : query.split("&")) {
                    int equals = pair.indexOf('=');
                    if (equals >= 0) {
                        result.put(URLDecoder.decode(pair.substring(0, equals), StandardCharsets.UTF_8),
                                URLDecoder.decode(pair.substring(equals + 1), StandardCharsets.UTF_8));
                    }
                }
            }
            return result;
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}

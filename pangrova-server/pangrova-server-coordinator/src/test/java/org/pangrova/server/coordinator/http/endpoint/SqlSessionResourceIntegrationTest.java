package org.pangrova.server.coordinator.http.endpoint;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.ws.rs.ext.ContextResolver;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.error.ErrorDetail;
import org.pangrova.common.client.query.SqlSessionRevisionResponse;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.persistence.query.postgresql.session.JdbcSqlSessionStore;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.api.authentication.AuthenticationResult;
import org.pangrova.security.api.authentication.Authenticator;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;

import javax.sql.DataSource;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual loopback HTTP, authenticated tenant resolution and PostgreSQL session receipts. */
class SqlSessionResourceIntegrationTest extends ContainerTestBase {
    private static final String ROOT = "/v1/sql-sessions";
    static final String TOKEN = "fixture-session-token";
    private static final String KEY = "fixture-open-1";
    private static final String OPEN = """
            {"properties":{"catalog":"warehouse","schema":"sales"},"lifetime_ms":300000}
            """;
    private static final ObjectMapper JSON = JsonMapperFactory.create();

    @Test
    void exactLifecycleSurvivesActualHttpCoordinatorReplacement() throws Exception {
        verify(MigratedPostgres.create());
    }

    static void verify(DataSource source) throws Exception {
        var tenantStore = new JdbcTenantStore(source);
        String tenantId = "session-tenant-" + UUID.randomUUID();
        String principal = "session-principal-" + UUID.randomUUID();
        tenantStore.createTenant(new Tenant(tenantId, "SQL session HTTP fixture", TenantStatus.ACTIVE,
                new ResourceQuota(0, 10, 10, 0, 0, 0, 0, 0), List.of(), List.of(), null, Map.of(),
                Instant.EPOCH, principal));
        tenantStore.addUserToTenant(tenantId, principal, TenantRole.MEMBER);
        var owner = new SqlSessionState.Owner(tenantId, principal);
        var store = new JdbcSqlSessionStore(source);
        SqlSessionRevisionResponse opened;
        SqlSessionState accepted;
        String queryId = UUID.randomUUID().toString();
        try (var first = new HttpFixture(source, principal)) {
            var response = first.post(OPEN, KEY);
            opened = success(response);
            assertThat(opened.revision()).isZero();
            assertThat(opened.properties()).containsExactlyInAnyOrderEntriesOf(
                    Map.of("catalog", "warehouse", "schema", "sales"));
            assertThat(response.body()).doesNotContain(KEY, tenantId, principal);
            assertThat(success(first.post("""
                    {"lifetime_ms":300000,"properties":{"schema":"sales","catalog":"warehouse"}}
                    """, KEY))).isEqualTo(opened);
            assertThat(success(first.get(ROOT + "/" + opened.sessionId()))).isEqualTo(opened);
            assertError(first.post("""
                    {"properties":{"catalog":"warehouse","schema":"changed"},"lifetime_ms":300000}
                    """, KEY), 409, "SESSION_OPEN_CONFLICT");

            // Ordinary malformed requests are rejected before a session is allocated.
            for (var body : List.of(
                    "{}",
                    """
                    {"properties":{},"lifetime_ms":1.5}
                    """,
                    """
                    {"properties":{"timezone":"Bad/Timezone"},"lifetime_ms":300000}
                    """,
                    """
                    {"properties":{"locale":"bad_locale"},"lifetime_ms":300000}
                    """,
                    """
                    {"properties":{"schema":"one","schema":"two"},"lifetime_ms":300000}
                    """,
                    """
                    {"properties":{},"lifetime_ms":300000} {}
                    """,
                    """
                    {"properties":{},"lifetime_ms":300000,"unrecognized":true}
                    """,
                    """
                    {"properties":{"schema":"%s"},"lifetime_ms":300000}
                    """.formatted("a".repeat(17_000)))) {
                assertError(first.post(body, "malformed-" + UUID.randomUUID()), 400, "REST_BAD_REQUEST");
            }
            assertError(first.post(OPEN, null), 400, "REST_BAD_REQUEST");
            assertError(first.post(OPEN, "ambiguous,key"), 400, "REST_BAD_REQUEST");

            // The existing durable SET authority represents an accepted query operation.
            // This fixture does not activate the public query selection or SET route.
            accepted = store.set(owner, new SqlSessionState.Mutation(queryId,
                    new SqlSessionState.Selection(opened.sessionId(), opened.revision()), "schema", "analytics"));
        }
        try (var second = new HttpFixture(source, principal)) {
            String head = ROOT + "/" + opened.sessionId();
            String receipt = head + "/receipts/" + queryId;
            var recovered = success(second.get(head));
            assertThat(recovered.revision()).isEqualTo(accepted.selection().revision());
            assertThat(recovered.properties()).containsEntry("schema", "analytics");
            assertThat(recovered.expiresAt()).isEqualTo(opened.expiresAt());
            assertThat(success(second.get(receipt))).isEqualTo(recovered);
            var advanced = store.set(owner, new SqlSessionState.Mutation(UUID.randomUUID().toString(),
                    accepted.selection(), "timezone", "UTC"));
            assertThat(success(second.get(head)).revision()).isEqualTo(advanced.selection().revision());
            assertThat(success(second.get(receipt))).isEqualTo(recovered);
            var closed = second.delete(head);
            assertThat(closed.statusCode()).isEqualTo(204);
            assertThat(closed.headers().firstValue("Cache-Control")).hasValue("no-store");
            assertThat(second.delete(head).statusCode()).isEqualTo(204);
            assertError(second.get(head), 404, "SESSION_UNAVAILABLE");
            assertThat(success(second.get(receipt))).isEqualTo(recovered);
            // Exact retry returns original receipt even though the active head is terminal.
            assertThat(success(second.post(OPEN, KEY))).isEqualTo(opened);
            assertError(second.get(head), 404, "SESSION_UNAVAILABLE");
        }
    }

    @Test
    void exactOpenReplayAtQuotaAndCapacityAfterCloseAcrossHttpReplacement() throws Exception {
        verifyQuota(MigratedPostgres.create());
    }

    static void verifyQuota(DataSource source) throws Exception {
        var tenantStore = new JdbcTenantStore(source);
        String tenantId = "session-quota-tenant-" + UUID.randomUUID();
        String principal = "session-quota-principal-" + UUID.randomUUID();
        tenantStore.createTenant(new Tenant(tenantId, "SQL session quota fixture", TenantStatus.ACTIVE,
                new ResourceQuota(0, 10, 10, 0, 0, 0, 0, 0), List.of(), List.of(), null, Map.of(),
                Instant.EPOCH, principal));
        tenantStore.addUserToTenant(tenantId, principal, TenantRole.MEMBER);
        SqlSessionRevisionResponse original;
        try (var first = new HttpFixture(source, principal)) {
            original = success(first.post(OPEN, KEY));
            for (int i = 0; i < 7; i++) success(first.post(OPEN, "quota-extra-" + i));
            assertError(first.post(OPEN, "quota-pending"), 429, "SESSION_ACTIVE_QUOTA");
            assertThat(success(first.post(OPEN, KEY))).isEqualTo(original);
        }
        try (var recovered = new HttpFixture(source, principal)) {
            assertError(recovered.post(OPEN, "quota-pending"), 429, "SESSION_ACTIVE_QUOTA");
            assertThat(success(recovered.post(OPEN, KEY))).isEqualTo(original);
            assertThat(recovered.delete(ROOT + "/" + original.sessionId()).statusCode()).isEqualTo(204);
            var next = success(recovered.post(OPEN, "quota-pending"));
            assertThat(next.sessionId()).isNotEqualTo(original.sessionId());
            assertThat(success(recovered.post(OPEN, KEY))).isEqualTo(original);
            assertError(recovered.post(OPEN, "quota-extra-final"), 429, "SESSION_ACTIVE_QUOTA");
        }
    }

    @Test
    void publicIdentityWithoutOriginalForegroundAuthenticationCannotOpenReadOrClose() throws Exception {
        verifyUnattested(MigratedPostgres.create());
    }

    static void verifyUnattested(DataSource source) throws Exception {
        var tenants = new JdbcTenantStore(source);
        String tenantId = "unattested-session-tenant-" + UUID.randomUUID();
        String principal = "unattested-session-principal-" + UUID.randomUUID();
        tenants.createTenant(new Tenant(tenantId, "SQL session authentication fixture", TenantStatus.ACTIVE,
                new ResourceQuota(0, 10, 10, 0, 0, 0, 0, 0), List.of(), List.of(), null, Map.of(),
                Instant.EPOCH, principal));
        tenants.addUserToTenant(tenantId, principal, TenantRole.MEMBER);
        var owner = new SqlSessionState.Owner(tenantId, principal);
        var store = new JdbcSqlSessionStore(source);
        SqlSessionRevisionResponse opened;
        String operation = UUID.randomUUID().toString();
        try (var authenticated = new HttpFixture(source, principal)) {
            opened = success(authenticated.post(OPEN, KEY));
        }
        var selected = store.set(owner, new SqlSessionState.Mutation(operation,
                new SqlSessionState.Selection(opened.sessionId(), opened.revision()), "schema", "analytics"));
        try (var bypass = new HttpFixture(source, principal, null, null, null, null, true)) {
            assertThat(bypass.post(OPEN, "unattested-open").statusCode()).isEqualTo(401);
            String path = ROOT + "/" + opened.sessionId();
            assertThat(bypass.get(path).statusCode()).isEqualTo(401);
            assertThat(bypass.get(path + "/receipts/" + operation).statusCode()).isEqualTo(401);
            assertThat(bypass.delete(path).statusCode()).isEqualTo(401);
        }
        assertThat(store.activeHead(owner, opened.sessionId())).isEqualTo(selected);
        try (var connection = source.getConnection();
                var count = connection.prepareStatement("SELECT count(*) FROM sql_sessions WHERE tenant_id=? AND principal=?")) {
            count.setString(1, tenantId);
            count.setString(2, principal);
            try (var rows = count.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isEqualTo(1);
            }
        }
    }

    private static SqlSessionRevisionResponse success(HttpResponse<String> response) throws Exception {
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Cache-Control")).hasValue("no-store");
        assertThat(response.headers().firstValue("Referrer-Policy")).hasValue("no-referrer");
        var fields = new HashSet<String>();
        JSON.readTree(response.body()).fieldNames().forEachRemaining(fields::add);
        assertThat(fields).containsExactlyInAnyOrder("session_id", "revision", "properties", "expires_at");
        return JSON.readValue(response.body(), SqlSessionRevisionResponse.class);
    }

    private static void assertError(HttpResponse<String> response, int status, String code) throws Exception {
        assertThat(response.statusCode()).isEqualTo(status);
        assertThat(response.headers().firstValue("Cache-Control")).hasValue("no-store");
        var error = JSON.readValue(response.body(), ErrorDetail.class);
        assertThat(error.errorCode()).isEqualTo(code);
        assertThat(error.stackTrace()).isNull();
    }

    static final class HttpFixture implements AutoCloseable {
        private final AuthenticationManager authentication;
        private final Server server;
        private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        HttpFixture(DataSource source, String principal) throws Exception {
            this(source, principal, null);
        }

        HttpFixture(DataSource source, String principal, org.pangrova.query.runtime.QueryManager queries)
                throws Exception {
            this(source, principal, queries, null, null, null);
        }

        HttpFixture(DataSource source, String principal, org.pangrova.query.runtime.QueryManager queries,
                String coordinatorId, String incarnation, QueryPeerRouting peers) throws Exception {
            this(source, principal, queries, coordinatorId, incarnation, peers, false);
        }

        HttpFixture(DataSource source, String principal, org.pangrova.query.runtime.QueryManager queries,
                String coordinatorId, String incarnation, QueryPeerRouting peers, boolean bypass) throws Exception {
            authentication = new AuthenticationManager(List.of(new FixtureAuthenticator(principal, bypass)));
            var config = new ResourceConfig();
            config.register(new AuthenticationFilter(authentication));
            config.register(new SqlSessionResource(new JdbcSqlSessionStore(source),
                    new TenantResolver(new JdbcTenantStore(source)), authentication));
            if (queries != null) {
                config.register(new QueryResource(queries, null, null,
                        new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory(),
                        new org.pangrova.server.coordinator.http.request.QueryStatusWaits(Runnable::run, null),
                        () -> coordinatorId == null ? null
                                : new QueryOwnerEndpoint(coordinatorId, incarnation, "127.0.0.1", port()), peers));
            }
            config.register(CoordinatorExceptionMapper.class);
            config.register(JacksonFeature.class);
            config.register(new ContextResolver<ObjectMapper>() {
                @Override public ObjectMapper getContext(Class<?> type) {
                    return JSON;
                }
            });
            var handler = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
            handler.setContextPath("/");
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

        int port() { return EmbeddedHttpServerFactory.getPort(server); }

        HttpResponse<String> post(String body, String key) throws Exception {
            var request = request(ROOT).header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body));
            if (key != null) request.header("Idempotency-Key", key);
            return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        }

        HttpResponse<String> get(String path) throws Exception {
            return client.send(request(path).GET().build(), HttpResponse.BodyHandlers.ofString());
        }

        HttpResponse<String> recover(String queryId, String ticket) throws Exception {
            return client.send(request("/v1/query/" + queryId + "/receipt-recovery")
                    .header(QueryOwnerEndpoint.ROUTE_HEADER, ticket).GET().build(), HttpResponse.BodyHandlers.ofString());
        }

        HttpResponse<String> delete(String path) throws Exception {
            return client.send(request(path).DELETE().build(), HttpResponse.BodyHandlers.ofString());
        }

        private HttpRequest.Builder request(String path) {
            return HttpRequest.newBuilder(URI.create("http://127.0.0.1:"
                    + EmbeddedHttpServerFactory.getPort(server) + path))
                    .timeout(Duration.ofSeconds(5)).header("Authorization", "Bearer " + TOKEN);
        }

        @Override public void close() throws Exception {
            try {
                server.stop();
            } finally {
                authentication.close();
            }
        }
    }

    private static final class FixtureAuthenticator implements Authenticator {
        private final String principal;
        private final boolean bypass;

        private FixtureAuthenticator(String principal, boolean bypass) {
            this.principal = principal;
            this.bypass = bypass;
        }

        @Override public boolean bypassesAuthentication() { return bypass; }
        @Override public String getName() { return "sql-session-fixture"; }
        @Override public void init(Map<String, String> config) { }
        @Override public AuthenticationResult authenticate(AuthenticationRequest request) {
            return TOKEN.equals(request.token())
                    ? AuthenticationResult.success(new UserIdentity(principal, Set.of(), Map.of(), Instant.EPOCH))
                    : AuthenticationResult.failure("Fixture authentication failed");
        }
        @Override public boolean supports(AuthenticationRequest request) { return request.token() != null; }
        @Override public boolean isHealthy() { return true; }
        @Override public void close() { }
    }
}

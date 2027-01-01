package org.pangrova.server.coordinator.http.endpoint;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.ws.rs.ext.ContextResolver;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/** Loopback HTTP session fixture with the production filter and exception mapper. Owns its authenticator. */
public class SqlSessionHttp implements AutoCloseable {
    private static final String ROOT = "/v1/sql-sessions";
    private final AuthenticationManager authentication;
    private final Server server;
    private final String token;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    public SqlSessionHttp(AuthenticationManager authentication, SqlSessionResource sessions, String token)
            throws Exception {
        this(authentication, sessions, token, null, null, null, null);
    }

    public SqlSessionHttp(AuthenticationManager authentication, SqlSessionResource sessions, String token,
            org.pangrova.query.runtime.QueryManager queries, String coordinatorId, String incarnation,
            QueryPeerRouting peers) throws Exception {
        this.authentication = authentication;
        this.token = token;
        var config = new ResourceConfig();
        config.register(new AuthenticationFilter(authentication, null, peers != null));
        config.register(sessions);
        if (queries != null) {
            var profiles = new org.pangrova.query.profiling.QueryProfileService(
                    new org.pangrova.query.audit.QueryAuditService(
                            new org.pangrova.persistence.query.memory.audit.InMemoryQueryAuditStore()));
            java.util.function.Supplier<QueryOwnerEndpoint> endpoint = () -> coordinatorId == null ? null
                    : new QueryOwnerEndpoint(coordinatorId, incarnation, "127.0.0.1", port());
            var profiler = new org.pangrova.observability.profiling.ProfilerEndpoint(
                    new org.pangrova.observability.noop.UnavailableProfiler());
            var resource = new QueryResource(queries, profiler, profiles,
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory(),
                    new org.pangrova.server.coordinator.http.request.QueryStatusWaits(this::execute, null),
                    endpoint, peers);
            config.register(resource);
            config.register(new QueryStatusResource(queries));
            config.register(new WebUiResource(queries, null, profiles, resource));
            if (peers != null) {
                var peer = new QueryPeerResource(resource, peers, endpoint);
                config.register(peer);
                config.register((jakarta.ws.rs.container.DynamicFeature) (route, registration) -> {
                    if (route.getResourceClass() == QueryPeerResource.class) {
                        registration.register((jakarta.ws.rs.container.ContainerResponseFilter) peer::signResponse,
                                jakarta.ws.rs.container.ContainerResponseFilter.class);
                    }
                }, jakarta.ws.rs.container.DynamicFeature.class);
            }
        }
        config.register(CoordinatorExceptionMapper.class);
        config.register(JacksonFeature.class);
        var mapper = JsonMapperFactory.create();
        config.register(new ContextResolver<ObjectMapper>() {
            @Override public ObjectMapper getContext(Class<?> type) { return mapper; }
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

    private void execute(Runnable action) { server.getThreadPool().execute(action); }

    int port() { return EmbeddedHttpServerFactory.getPort(server); }

    public String ticket(QueryPeerRouting peers, String coordinatorId, String incarnation,
            String queryId, String principal) {
        var endpoint = new QueryOwnerEndpoint(coordinatorId, incarnation, "127.0.0.1", port());
        return peers.issue(endpoint, queryId, principal).routeTicket();
    }

    public HttpResponse<String> relay(String path, String ticket) throws Exception {
        return client.send(request(path).header(QueryOwnerEndpoint.ROUTE_HEADER, ticket).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    public HttpResponse<String> cancel(String queryId) throws Exception {
        return client.send(request("/v1/query/" + queryId + "/cancel")
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    public java.util.concurrent.CompletableFuture<HttpResponse<String>> waitForChange(
            String id, long version, String observer) {
        var path = "/v1/query/" + id + "/state?afterVersion=" + version + "&waitMs=4000";
        return client.sendAsync(request(path).header("X-Pangrova-Query-Observer", observer).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    public HttpResponse<String> post(String body, String key) throws Exception {
        var request = request(ROOT).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (key != null) request.header("Idempotency-Key", key);
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    public HttpResponse<String> get(String path) throws Exception {
        return client.send(request(path).GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    HttpResponse<String> recover(String queryId, String ticket) throws Exception {
        return client.send(request("/v1/query/" + queryId + "/receipt-recovery")
                .header(QueryOwnerEndpoint.ROUTE_HEADER, ticket).GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    public HttpResponse<String> delete(String path) throws Exception {
        return client.send(request(path).DELETE().build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:"
                + EmbeddedHttpServerFactory.getPort(server) + path))
                .timeout(Duration.ofSeconds(5)).header("Authorization", "Bearer " + token);
    }

    @Override public void close() throws Exception {
        try {
            server.stop();
        } finally {
            authentication.close();
        }
    }
}

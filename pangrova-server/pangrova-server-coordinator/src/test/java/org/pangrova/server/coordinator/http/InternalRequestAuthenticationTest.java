package org.pangrova.server.coordinator.http;

import org.pangrova.coordinator.testinfra.QueryManagerTestContexts;

import static org.assertj.core.api.Assertions.assertThat;

import org.pangrova.common.client.constants.ApiVersion;
import org.pangrova.metadata.api.catalog.CatalogDeploymentLookup;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.QueryDispatcherContext;
import org.pangrova.coordinator.query.task.TaskStatusReceiver;
import org.pangrova.coordinator.query.task.TaskStatusReceiverContext;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.coordinator.testinfra.SourceFreeQueryFixture;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.auth.oauth2.OAuth2Authenticator;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;

/**
 * Regression test for the internal-auth shared secret being omitted from
 * wired into the coordinator {@code AuthenticationFilter}, so with user OAuth2/LDAP auth enabled,
 * worker→coordinator internal calls (heartbeat/registration/task status) carrying the internal
 * secret were wrongly rejected with HTTP 401.
 *
 * <p>This test starts a real {@link CoordinatorHttpServer} with a production OAuth2 authenticator,
 * real signed OIDC discovery/JWKS authority, and an internal secret
 * configured via {@link CoordinatorHttpServerContext#internalAuthSecret()}. It asserts that an
 * internal request carrying the secret is accepted (NOT 401), while external requests without the
 * secret are still rejected.</p>
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class InternalRequestAuthenticationTest {

    private static final String SECRET = "super-internal-secret";
    private static final String HEARTBEAT = """
            {"worker_id":"unregistered-auth-worker", "memory_pressure":"NONE", "worker_execution_identity": {
                "admission_domain_id":"00000000-0000-0000-0000-0000000000d1",
                "incarnation_id":"00000000-0000-0000-0000-0000000000e1"}}
            """;

    private CoordinatorHttpServer httpServer;
    private SignedOidcIssuer issuer;
    private OAuth2Authenticator authenticator;
    private AuthenticationManager authManager;
    private RemoteTaskDispatcher transport;
    private HttpClient httpClient;
    private String baseUrl;

    @BeforeAll
    void setUp() throws Exception {
        try {
            issuer = new SignedOidcIssuer();
            authenticator = new OAuth2Authenticator();
            authenticator.init(Map.of("issuerUri", issuer.uri(), "audience", "internal-auth-tests"));
            authManager = new AuthenticationManager(List.of(authenticator));
            var tracing = new NoOpTracingProvider();
            transport = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), tracing, SECRET);
            var taskTracker = new CoordinatorTaskTracker();
            var workerManager = new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry());
            var dispatcherContext = QueryDispatcherContext.withDefaults(new SqlCompiler(), null, null, null,
                    transport, new TaskScheduler(new LoadBalancedStrategy(), ignoredTenantForPlacement -> java.util.Optional.empty()), workerManager, taskTracker,
                    null, null, null, 0L);
            var dispatcher = new QueryDispatcher(SourceFreeQueryFixture.withPolicies(dispatcherContext), null);
            var queryManager = new QueryManager(QueryManagerTestContexts.minimal(dispatcher, tracing));
            var receiverContext = TaskStatusReceiverContext.withoutSpeculation(
                    queryManager, taskTracker, workerManager, new org.pangrova.persistence.query.memory.transaction.InMemoryWriteCommitJournal());
            var receiver = new TaskStatusReceiver(receiverContext);
            var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of("native.storage.s3.secret-key", "${ENV:KEY}"), "", java.util.Set.of("tenant"), "inc", 3);
            CatalogDeploymentLookup deployments = (name, incarnation, revision) ->
                    java.util.Optional.of(descriptor).filter(original -> original.name().equals(name)
                            && original.incarnationId().equals(incarnation) && original.revision() == revision);
            var serverContext = new CoordinatorHttpServerContext(
                    receiver, queryManager, null, authManager, null, workerManager,
                    null, null, null, deployments, SECRET, null, null, null, null, null,
                    null, null, null, null, null, null, null);
            httpServer = new CoordinatorHttpServer(0, serverContext);
            httpServer.start();
            baseUrl = "http://127.0.0.1:" + httpServer.getPort();
            httpClient = HttpClient.newHttpClient();
        } catch (Exception | Error failure) {
            try {
                tearDown();
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    @AfterAll
    void tearDown() throws Exception {
        Exception failure = null;
        AutoCloseable authOwner = authManager == null ? authenticator : authManager;
        for (var owner : new AutoCloseable[]{httpServer == null ? null : httpServer::stop,
                transport, authOwner, issuer}) {
            if (owner == null) {
                continue;
            }
            try {
                owner.close();
            } catch (Exception cleanup) {
                if (failure == null) {
                    failure = cleanup;
                } else {
                    failure.addSuppressed(cleanup);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    @Test
    void internalRequestWithSecretIsNotRejectedWhenOAuthEnabled() throws Exception {
        // Worker heartbeat is a real internal endpoint registered by WorkerResource.
        HttpResponse<String> response = post("/v1/worker/heartbeat", HEARTBEAT, "Bearer " + SECRET);

        // The internal secret must short-circuit the OAuth2/LDAP filter. Before the fix the
        // filter never received the secret, so this returned 401.
        assertThat(response.statusCode())
                .as("internal request carrying the secret must bypass OAuth2/LDAP auth")
                .isNotEqualTo(401);
        assertThat(response.statusCode()).isEqualTo(409);
        assertThat(response.body()).contains("re-register", "unregistered-auth-worker");
    }

    @Test
    void externalRequestWithoutSecretIsStillRejected() throws Exception {
        HttpResponse<String> response = post("/v1/worker/heartbeat", HEARTBEAT, "Bearer not-the-secret");

        assertThat(response.statusCode())
                .as("external requests without the internal secret must still be 401 under OAuth2/LDAP")
                .isEqualTo(401);
    }

    @Test
    void externalRequestWithNoAuthHeaderIsStillRejected() throws Exception {
        HttpResponse<String> response = post("/v1/worker/heartbeat", HEARTBEAT, null);

        assertThat(response.statusCode()).isEqualTo(401);
    }

    @Test
    void actualSignedExternalIdentityCannotActAsWorker() throws Exception {
        String token = issuer.token("internal-auth-tests", true);
        var identity = authManager.authenticate(new AuthenticationRequest(
                null, null, token, null, Map.of(), "127.0.0.1"));
        assertThat(identity.success()).isTrue();
        assertThat(identity.userIdentity().principal()).isEqualTo("alice");
        var response = post("/v1/worker/heartbeat", HEARTBEAT, "Bearer " + token);
        assertThat(response.statusCode()).isEqualTo(403);
        assertThat(response.body()).contains("ACCESS_DENIED", "USER_ERROR").doesNotContain(SECRET);
    }

    @Test
    void exactDeploymentLookupOnlyServesInternalRequestsWithoutMetadataService() throws Exception {
        var path = "/v1/internal/catalog-deployments/lake?incarnation=inc&revision=3";
        var response = get(path, SECRET);
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("${ENV:KEY}", "tenant").doesNotContain(SECRET);
        assertThat(get(path.replace("revision=3", "revision=4"), SECRET).statusCode()).isEqualTo(404);
        assertThat(get(path.replace("=inc", "=old"), SECRET).statusCode()).isEqualTo(404);
        assertThat(get(path, "invalid").statusCode()).isEqualTo(401);
        var user = issuer.token("internal-auth-tests", true);
        assertThat(get(path, user).statusCode()).isEqualTo(403);
        assertThat(get("/v1/namespaces", user).statusCode()).isEqualTo(404);
    }

    private HttpResponse<String> get(String path, String token) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(baseUrl + path))
                .header(ApiVersion.HEADER_NAME, Integer.toString(ApiVersion.CURRENT))
                .header("Authorization", "Bearer " + token).GET().build();
        return httpClient.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(String path, String body, String authHeader)
            throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (authHeader != null) {
            builder.header("Authorization", authHeader);
        }
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

}

package org.pangrova.server.coordinator.bootstrap;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.QueryExecution;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.query.SqlSessionOpenRequest;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.persistence.jdbc.migration.SchemaMigrationRunner;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.postgresql.ds.PGSimpleDataSource;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Actual production Coordinator startup, OIDC tenant authority, HTTP and control-plane Arrow results. */
class SqlSessionBootstrapIntegrationTest extends ContainerTestBase {
    private static final String AUDIENCE = "sql-session-bootstrap-tests";
    private static final String PRINCIPAL = "alice";
    private static final String OPEN_KEY = "bootstrap-session-open";
    private static final String SET_KEY = "bootstrap-session-set";
    private static final String SET_SQL = "SET 'schema' = 'team''s_sales'";
    private static final String SET_VALUE = "team's_sales";

    @TempDir Path temporary;

    @Test
    void qualifiedBootstrapsExposeActualSqlSessionAndSetRecovery() throws Exception {
        var jetty = (Logger) LoggerFactory.getLogger("org.eclipse.jetty");
        Level prior = jetty.getLevel();
        jetty.setLevel(Level.INFO);
        try {
            verify((PGSimpleDataSource) MigratedPostgres.create(), temporary);
        } finally {
            jetty.setLevel(prior);
        }
    }

    static void verify(PGSimpleDataSource source, Path temporary) throws Exception {
        SchemaMigrationRunner.migrate(source);
        var tenant = new JdbcTenantStore(source);
        String tenantId = "session-bootstrap-" + UUID.randomUUID();
        var quota = new ResourceQuota(1L << 30, 16, 100, 60_000, 1L << 30, 100, 1L << 40, 1L << 40);
        tenant.createTenant(new Tenant(tenantId, "Session bootstrap fixture", TenantStatus.ACTIVE, quota,
                List.of(), List.of(), null, Map.of(), Instant.EPOCH, "test"));
        tenant.addUserToTenant(tenantId, PRINCIPAL, TenantRole.MEMBER);
        var jdbc = new CoordinatorBootstrapConfig.MetadataJdbcConfig(
                source.getURL(), source.getUser(), source.getPassword());
        String peerKey = UUID.randomUUID().toString() + UUID.randomUUID();
        try (var issuer = new SignedOidcIssuer()) {
            var disabled = new CoordinatorBootstrap(configuration("without-state", issuer.uri(), jdbc, peerKey));
            disabled.start();
            try {
                // Authorized normal client with no local durable statement ownership: route is absent.
                var response = HttpClient.newHttpClient().send(HttpRequest.newBuilder(
                                URI.create("http://127.0.0.1:" + disabled.getHttpPort() + "/v1/sql-sessions"))
                        .timeout(Duration.ofSeconds(10)).header("Authorization", "Bearer " + issuer.token(AUDIENCE, true))
                        .header("Content-Type", "application/json").header("Idempotency-Key", "disabled-open")
                        .POST(HttpRequest.BodyPublishers.ofString("""
                                {"properties":{"schema":"initial"},"lifetime_ms":300000}
                                """)).build(), HttpResponse.BodyHandlers.ofString());
                assertThat(response.statusCode()).isEqualTo(404);
            } finally {
                disabled.shutdown();
            }

            var first = new CoordinatorBootstrap(configuration("first-session", issuer.uri(), jdbc, peerKey),
                    temporary.resolve("first"));
            var second = new CoordinatorBootstrap(configuration("second-session", issuer.uri(), jdbc, peerKey),
                    temporary.resolve("second"));
            first.start();
            try {
                second.start();
                try {
                    exercise(first, second, issuer, source);
                } finally {
                    second.shutdown();
                }
            } finally {
                first.shutdown();
            }
        }
    }

    private static void exercise(CoordinatorBootstrap first, CoordinatorBootstrap second,
            SignedOidcIssuer issuer, PGSimpleDataSource source) throws Exception {
        var request = new SqlSessionOpenRequest(Map.of("catalog", "warehouse", "schema", "initial"), 300_000);
        SubmitQueryResponse accepted;
        org.pangrova.common.client.query.SqlSessionRevisionResponse original;
        org.pangrova.common.client.query.SqlSessionRevisionResponse mutation;
        try (var user = client(first, issuer); var other = client(second, issuer)) {
            var stateless = user.beginQuery(SET_SQL, Map.of()).awaitStatus(
                    QueryWaitTarget.TERMINAL, System.currentTimeMillis() + 15_000);
            assertThat(stateless.state()).isEqualTo("FAILED");
            assertThat(stateless.error().errorCode()).isEqualTo(PangrovaErrorCode.PARSER_UNSUPPORTED_FEATURE.getCode());
            original = user.openSqlSession(request, OPEN_KEY);
            assertThat(other.openSqlSession(request, OPEN_KEY)).isEqualTo(original);
            var extras = new ArrayList<UUID>();
            for (int i = 0; i < 7; i++) {
                extras.add(user.openSqlSession(request, "bootstrap-extra-" + i).sessionId());
            }
            assertThatThrownBy(() -> other.openSqlSession(request, "bootstrap-at-limit"))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("SQL_SESSION_ACTIVE_QUOTA"));
            assertThat(other.openSqlSession(request, OPEN_KEY)).isEqualTo(original);
            other.closeSqlSession(extras.remove(0));
            extras.add(other.openSqlSession(request, "bootstrap-at-limit").sessionId());
            for (UUID extra : extras) user.closeSqlSession(extra);

            for (String literal : List.of("NULL", "TRUE", "42", "DATE '2026-12-01'")) {
                var invalid = user.beginSessionQuery("SET schema = " + literal, Map.of(),
                        original.selection(), "invalid-set-" + UUID.randomUUID());
                var terminal = invalid.awaitStatus(QueryWaitTarget.TERMINAL, System.currentTimeMillis() + 15_000);
                assertThat(terminal.state()).isEqualTo("FAILED");
                assertThat(terminal.error().errorCode())
                        .isEqualTo(PangrovaErrorCode.VALIDATION_INVALID_ARGUMENT.getCode());
                assertThat(other.getSqlSession(original.sessionId())).isEqualTo(original);
                assertThatThrownBy(() -> other.getSqlSessionReceipt(
                        original.sessionId(), UUID.fromString(invalid.submission().queryId())))
                        .isInstanceOf(PangrovaClientException.class);
            }

            var query = user.beginSessionQuery(SET_SQL, Map.of(), original.selection(), SET_KEY);
            accepted = query.submission();
            assertThat(accepted.ownerEndpoint()).isNotNull();
            assertThat(accepted.ownerEndpoint().routeTicket()).isNotBlank();
            var status = ready(query);
            assertThat(status.resultDisposition()).isEqualTo(ResultDisposition.STREAM);
            // Actual CoordinatorResultService and Arrow writer, not a fixture result endpoint.
            try (var rows = user.openResult(status.resultEndpoint(), System.currentTimeMillis() + 15_000)) {
                assertThat(rows.columns()).extracting(column -> column.name()).containsExactly("session_id", "revision");
                assertThat(rows.next()).isTrue();
                assertThat(rows.value(0).toString()).isEqualTo(original.sessionId().toString());
                assertThat(((Number) rows.value(1)).longValue()).isEqualTo(1);
                assertThat(rows.next()).isFalse();
            }
            var anchors = new JdbcExecutionAnchorStore(source);
            await().atMost(Duration.ofSeconds(15)).until(() -> anchors.isQueryRetired(accepted.queryId()));
            mutation = other.getSqlSessionReceipt(original.sessionId(), UUID.fromString(accepted.queryId()));
            assertThat(mutation.revision()).isEqualTo(1);
            assertThat(mutation.properties()).containsEntry("schema", SET_VALUE);
            assertThat(other.getSqlSession(original.sessionId())).isEqualTo(mutation);
            assertThat(other.submitSessionQuery(SET_SQL, Map.of(), original.selection(), SET_KEY)).isEqualTo(accepted);
        }
        // Shut down the original real owner only after physical result drain; the second
        // Coordinator serves a signed recovered terminal receipt without reissuing the SET.
        first.shutdown();
        try (var other = client(second, issuer)) {
            var recovered = other.resumeQuery(accepted).awaitStatus(
                    QueryWaitTarget.TERMINAL, System.currentTimeMillis() + 15_000);
            assertThat(recovered.recovered()).isTrue();
            assertThat(recovered.state()).isEqualTo("FINISHED");
            assertThat(recovered.resultDisposition()).isEqualTo(ResultDisposition.UNAVAILABLE);
            assertThat(recovered.resultEndpoint()).isNull();
            assertThat(other.submitSessionQuery(SET_SQL, Map.of(), original.selection(), SET_KEY)).isEqualTo(accepted);
            other.closeSqlSession(original.sessionId());
            assertThat(other.getSqlSessionReceipt(original.sessionId(), UUID.fromString(accepted.queryId())))
                    .isEqualTo(mutation);
        }
    }

    private static org.pangrova.common.client.query.QueryStatusResponse ready(QueryExecution query) {
        long deadline = System.currentTimeMillis() + 15_000;
        while (true) {
            var status = query.awaitStatus(QueryWaitTarget.RESULT_OR_TERMINAL, deadline);
            if (status.resultDisposition() != ResultDisposition.PENDING) return status;
        }
    }

    private static PangrovaRestClient client(CoordinatorBootstrap coordinator, SignedOidcIssuer issuer)
            throws Exception {
        return PangrovaRestClient.builder().coordinatorHost("127.0.0.1").coordinatorPort(coordinator.getHttpPort())
                .authentication(ClientAuthentication.bearer(issuer.token(AUDIENCE, true))).build();
    }

    private static CoordinatorBootstrapConfig configuration(String label, String issuer,
            CoordinatorBootstrapConfig.MetadataJdbcConfig jdbc, String peerKey) {
        var core = new CoordinatorBootstrapConfig.CoreConfig(label + "-" + UUID.randomUUID(), 0,
                CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS, CoordinatorDeploymentRole.QUERY, "127.0.0.1");
        var base = CoordinatorBootstrapConfig.FeatureFlags.allDisabled();
        var flags = new CoordinatorBootstrapConfig.FeatureFlags(false, true, true, false, false,
                false, true, false, false, false, false, false, false,
                base.shuffleMode(), List.of(), base.shuffleProvider(), Map.of());
        var security = new CoordinatorBootstrapConfig.SecurityConfig(
                java.util.Optional.of(CoordinatorAuthenticatorFactories.select("OAUTH2")),
                "sql-session-bootstrap-internal-secret", Map.of("issuerUri", issuer, "audience", AUDIENCE), peerKey);
        return new CoordinatorBootstrapConfig(core, flags, CoordinatorBootstrapConfig.QueryConfig.defaults(),
                CoordinatorBootstrapConfig.TransportConfig.defaults(),
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(), jdbc, security, null);
    }
}

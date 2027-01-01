package org.pangrova.server.coordinator.testinfra;



import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.pangrova.server.coordinator.bootstrap.CoordinatorBootstrap;
import org.pangrova.server.coordinator.bootstrap.CoordinatorBootstrapConfig;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.transport.client.FlightResultFetcher;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import static org.pangrova.server.coordinator.testinfra.QuerySubmissionTestSupport.assertAdmissionThenWorkerFailure;
import static org.assertj.core.api.Assertions.assertThat;

/** Real HTTP admission integration, not a Native SQL execution or multi-worker E2E test. */
public class SignedOidcCoordinatorTestBaseTest extends SignedOidcCoordinatorTestBase {
    private CoordinatorBootstrap coordinator;
    private org.pangrova.common.client.result.ResultEndpoint held;

    @AfterEach
    void stopCoordinator() throws Exception {
        try {
            if (held != null) {
                try (var fetcher = new FlightResultFetcher();
                     var cursor = fetcher.open(held, System.currentTimeMillis() + 5_000)) {
                    assertThat(cursor.next()).isFalse();
                }
            }
        } finally {
            if (coordinator != null) coordinator.shutdown();
        }
    }

    @Test
    void signedActiveTenantReachesWorkerAdmission() throws Exception {
        coordinator = startAuthorizedCoordinator(CoordinatorBootstrapConfig.withDefaults("fixture-positive", 0));
        var response = submit(true);
        assertAdmissionThenWorkerFailure(coordinator.getQueryManager(), response);
    }

    @Test
    void exhaustedQuotaReturns429BeforeWorkerDispatch() throws Exception {
        startExhaustedTenant();
        var response = submit(true);
        assertThat(response.statusCode()).isEqualTo(429);
        assertThat(response.body()).contains("TENANT-0001", "USER_ERROR", "quota exceeded");
        assertThat(response.body()).doesNotContain("COORDINATOR-0001");
    }

    @Test
    void missingIdentityIsRejectedBeforeQuotaEvaluation() throws Exception {
        startExhaustedTenant();
        var response = submit(false);
        assertThat(response.statusCode()).isEqualTo(401);
        assertThat(response.body()).doesNotContain("TENANT-0001");
    }

    @Test
    void controlAuthenticationPreservesFeatureFlagsAndRejectsUnsignedTraffic() throws Exception {
        var original = CoordinatorBootstrapConfig.withDefaults("fixture-control", 0);
        var secured = withControlAuthentication(original);
        assertThat(secured.securityEnabled()).isTrue();
        assertThat(secured.core().metadataCache()).isNotNull();
        assertThat(secured.tenantEnabled()).isFalse();
        assertThat(secured.streamingEnabled()).isFalse();
        assertThat(secured.resilienceEnabled()).isFalse();
        assertThat(secured.securityConfig().requireAuthenticator().providerId())
                .isEqualTo("OAUTH2");
        coordinator = startAuthorizedCoordinator(secured);
        assertThat(submit(false).statusCode()).isEqualTo(401);
        var request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + coordinator.getHttpPort() + "/v1/query/submit"))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer unsigned-token")
                .POST(HttpRequest.BodyPublishers.ofString("{\"query\":\"SELECT 1\"}")).build();
        assertThat(HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString()).statusCode())
                .isEqualTo(401);
    }

    private void startExhaustedTenant() throws Exception {
        coordinator = startAuthorizedCoordinator(CoordinatorBootstrapConfig.withDefaults("fixture-quota", 0), 1);
        var accepted = submit(coordinator, authorizationHeader(), "SHOW CATALOGS");
        assertThat(accepted.statusCode()).as(accepted.body()).isEqualTo(200);
        var receipt = JsonMapperFactory.shared().readValue(accepted.body(), SubmitQueryResponse.class);
        held = QuerySubmissionTestSupport.awaitResultOrTerminal(coordinator.getQueryManager(), receipt).endpoint();
        assertThat(held).isNotNull();
    }

    public static void requireExhausted(CoordinatorBootstrap host, SignedOidcIssuer issuer) throws Exception {
        var missing = submit(host, null, "SELECT 1");
        assertThat(missing.statusCode()).isEqualTo(401);
        assertThat(missing.body()).doesNotContain("TENANT-0001");
        assertThat(submit(host, "Bearer unsigned-token", "SELECT 1").statusCode()).isEqualTo(401);
        var response = submit(host, "Bearer " + issuer.token("pangrova", true, "lake-owner"), "SELECT 1");
        assertThat(response.statusCode()).as(response.body()).isEqualTo(429);
        assertThat(response.body()).contains("TENANT-0001", "USER_ERROR", "quota exceeded")
                .doesNotContain("COORDINATOR-0001");
    }

    public static void requireAdmission(CoordinatorBootstrap host, SignedOidcIssuer issuer) throws Exception {
        assertAdmissionThenWorkerFailure(host.getQueryManager(),
                submit(host, "Bearer " + issuer.token("pangrova", true, "lake-owner"), "SELECT 1"));
    }

    private HttpResponse<String> submit(boolean authenticated) throws Exception {
        return submit(coordinator, authenticated ? authorizationHeader() : null, "SELECT 1");
    }

    private static HttpResponse<String> submit(CoordinatorBootstrap host, String auth, String sql) throws Exception {
        var request = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + host.getHttpPort() + "/v1/query/submit"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"query\":\"" + sql + "\"}"));
        if (auth != null) request.header("Authorization", auth);
        return HttpClient.newHttpClient().send(request.build(), HttpResponse.BodyHandlers.ofString());
    }
}

package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Map;

import static org.pangrova.server.coordinator.testinfra.QuerySubmissionTestSupport.assertAdmissionThenWorkerFailure;
import static org.assertj.core.api.Assertions.assertThat;

/** Verifies the production Coordinator bootstrap admission and resilience wiring. */
class ResilienceChainTest extends org.pangrova.server.coordinator.testinfra.SignedOidcCoordinatorTestBase {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private CoordinatorBootstrap bootstrap;

    @AfterEach
    void tearDown() {
        shutdownBootstrap();
    }

    @Test
    void coordinatorBootstrapStartsWithResilienceComponents() throws Exception {
        CoordinatorBootstrapConfig config =
                CoordinatorBootstrapConfig.withDefaults("coord-resilience", 0);
        bootstrap = startAuthorizedCoordinator(config);

        assertThat(bootstrap.isStarted()).isTrue();
        assertThat(bootstrap.getHttpPort()).isGreaterThan(0);

        HttpResponse<String> resp = submitQuery(bootstrap.getHttpPort(), "SELECT 1");
        assertAdmissionThenWorkerFailure(bootstrap.getQueryManager(), resp);
    }

    private void shutdownBootstrap() {
        if (bootstrap != null) {
            bootstrap.shutdown();
            bootstrap = null;
        }
    }

    private HttpResponse<String> submitQuery(int port, String sql)
            throws Exception {
        String body = MAPPER.writeValueAsString(Map.of("query", sql));
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/v1/query/submit"))
                .header("Content-Type", "application/json")
                .header("Authorization", authorizationHeader())
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
    }
}

package org.pangrova.testing.integration.e2e.speculation;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Real ordinary query/Native/Flight read of a retained logical version, without export storage. */
@E2ETest
class IndependentDatasetSnapshotE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String SOURCE = "spec_catalog.default.reference_source";
    private static final String DATASET = "spec_catalog.default.reference_dataset";
    private static final String API = "/v1/training-datasets/spec_catalog/default/reference_dataset/versions/1";

    @Test
    void snapshotDatasetPublishesAndReadsOldSourceWithoutMaterializationOrOrdinalClaim() throws Exception {
        try (var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            try {
                processes.startCoordinatorAndFirstWorker();
                // The default local artifact root is distinct from this source
                // warehouse: the snapshot strategy must not require artifact scope.
                processes.createSourceCatalog();
                processes.startSecondWorker();
                assertThat(Set.of(processes.coordinatorPid(), processes.pid("local-worker-1"),
                        processes.pid("local-worker-2"), ProcessHandle.current().pid())).hasSize(4);
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT, score BIGINT)", FLIGHT);
                processes.command("INSERT INTO " + SOURCE + " VALUES (1, 14), (7, 28), (9, 35)", FLIGHT);
                long snapshot = scalar(processes, "SELECT snapshot_id FROM " + SOURCE + "$refs WHERE name='main'");
                assertThat(snapshot).isPositive();
                processes.command("INSERT INTO " + SOURCE + " VALUES (11, 56)", FLIGHT);
                Instant retention = Instant.now().plus(Duration.ofMinutes(3));
                String definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                        "source_snapshots", Map.of(SOURCE, Long.toString(snapshot)),
                        "source_query", "SELECT id, score FROM " + SOURCE + " WHERE score >= 28",
                        "schema", Map.of("id", "BIGINT", "score", "BIGINT"), "lineage", List.of(SOURCE),
                        "retention_until_epoch_ms", retention.toEpochMilli(), "read_strategy", "SNAPSHOT"));
                processes.query("CREATE TRAINING DATASET " + DATASET + " VERSION 1 AS '"
                        + definition.replace("'", "''") + "'", FLIGHT);
                processes.query("ALTER TRAINING DATASET " + DATASET + " PUBLISH VERSION 1", FLIGHT);
                var api = new Api(processes);
                var metadata = api.get(API);
                assertThat(metadata.path("state").asText()).isEqualTo("PUBLISHED");
                assertThat(metadata.path("readStrategy").asText()).isEqualTo("SNAPSHOT");
                assertThat(metadata.path("readCapability").asText()).isEqualTo("SNAPSHOT_SQL");
                for (String absent : List.of("jobId", "generation", "splitRowCounts", "orderVersion", "epoch")) {
                    assertThat(metadata.path(absent).isNull() || metadata.path(absent).isMissingNode()).isTrue();
                }
                assertThat(metadata.path("manifestSha256").asText()).matches("[0-9a-f]{64}");
                assertThat(scalar(processes, "SELECT COUNT(*) FROM " + SOURCE + "$refs WHERE type='TAG' "
                        + "AND snapshot_id=" + snapshot)).isPositive();

                var request = JsonMapperFactory.shared().valueToTree(Map.of(
                        "manifestSha256", metadata.path("manifestSha256").asText()));
                var opened = api.json("POST", API + "/open-snapshot", request);
                assertThat(opened.path("manifestSha256")).isEqualTo(metadata.path("manifestSha256"));
                String readId = opened.path("readId").asText();
                var endpoint = JsonMapperFactory.shared().treeToValue(opened.path("resultEndpoint"),
                        ResultEndpoint.class);
                assertThat(endpoint.protocol()).isEqualTo(FLIGHT.value());
                var result = new ArrayList<Long>();
                try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build();
                     var stream = client.openResult(endpoint, opened.path("admissionDeadlineEpochMs").asLong())) {
                    assertThat(stream.columns()).extracting(column -> column.name()).containsExactly("id", "score");
                    while (stream.next()) {
                        result.add(((Number) stream.value(0)).longValue());
                    }
                }
                // A normal snapshot query promises the exact selected data, not a global ordering.
                assertThat(result).containsExactlyInAnyOrder(7L, 9L);
                await("ordinary snapshot query terminal success").atMost(Duration.ofSeconds(30))
                        .untilAsserted(() -> assertThat(processes.status(readId).state()).isEqualTo("FINISHED"));
                assertThat(api.request("DELETE", "/v1/training-datasets/reads/" + readId, null).statusCode())
                        .isEqualTo(204);
                await("whole ordinary execution retires").atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                        assertThat(readState(processes, readId)).isEqualTo("DRAINED"));
                processes.query("ALTER TRAINING DATASET " + DATASET + " RETIRE VERSION 1", FLIGHT);
                assertThat(api.request("POST", API + "/open-snapshot", request).statusCode()).isEqualTo(409);
                await("logical source retention and release").pollInterval(Duration.ofSeconds(2))
                        .atMost(Duration.ofMinutes(4)).untilAsserted(() ->
                                assertThat(api.get(API).path("state").asText()).isEqualTo("RETIRED"));
                assertThat(Instant.now()).isAfterOrEqualTo(retention);
                assertThat(scalar(processes, "SELECT COUNT(*) FROM " + SOURCE + "$refs WHERE type='TAG' "
                        + "AND snapshot_id=" + snapshot)).isZero();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Dataset snapshot E2E diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static long scalar(IndependentLocalProcesses processes, String sql) throws Exception {
        try (var c = processes.openJdbc(); var query = c.createStatement(); var rows = query.executeQuery(sql)) {
            assertThat(rows.next()).isTrue();
            long value = rows.getLong(1);
            assertThat(rows.next()).isFalse();
            return value;
        }
    }

    private static String readState(IndependentLocalProcesses processes, String queryId) throws Exception {
        try (var c = processes.metadataDataSource().getConnection(); var query = c.prepareStatement(
                "SELECT state FROM training_dataset_read_leases WHERE read_id=?")) {
            query.setString(1, queryId);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getString(1);
            }
        }
    }

    private static final class Api {
        private final IndependentLocalProcesses processes;
        private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        private Api(IndependentLocalProcesses processes) { this.processes = processes; }

        HttpResponse<String> request(String method, String path, JsonNode body) throws Exception {
            var auth = ClientAuthentication.basic(ProcessSecurityAuthority.USER, ProcessSecurityAuthority.PASSWORD);
            var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + processes.coordinatorPort() + path))
                    .timeout(Duration.ofSeconds(90)).header("Authorization", auth.authorizationHeader())
                    .header("Accept", "application/json");
            if (body != null) request.header("Content-Type", "application/json");
            return http.send(request.method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(JsonMapperFactory.shared().writeValueAsString(body))).build(),
                    HttpResponse.BodyHandlers.ofString());
        }

        JsonNode get(String path) throws Exception { return json("GET", path, null); }

        JsonNode json(String method, String path, JsonNode body) throws Exception {
            var response = request(method, path, body);
            assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
            return JsonMapperFactory.shared().readTree(response.body());
        }
    }
}

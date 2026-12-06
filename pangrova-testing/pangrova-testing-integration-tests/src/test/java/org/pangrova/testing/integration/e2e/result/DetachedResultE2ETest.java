package org.pangrova.testing.integration.e2e.result;

// behaviour: result.detach-reopen

import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.QueryExecution;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;
import org.pangrova.testing.integration.e2e.fixture.catalog.TestConnectorFactory;
import org.pangrova.transport.client.DetachedResult;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.BitSet;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * E2E: a result stream detached by its reader stays resumable on the Native worker.
 *
 * <p>Validates: WP10 D13.</p>
 */
@DisplayName("Detached Result E2E")
class DetachedResultE2ETest extends SqlE2ETestBase {

    private static final String CATALOG = "iceberg_catalog";
    private static final String SCHEMA = "default";
    private static final int ROWS = 4_096;
    private static final int INSERT_BATCH = 1_024;
    private static final String PAYLOAD = "x".repeat(512);
    private static final Duration TIMEOUT = Duration.ofSeconds(120);

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(ConnectorTestConfig.icebergLocal(CATALOG, SCHEMA, icebergWarehouse().toString()));
    }

    @BeforeAll
    static void loadTestData() {
        isDockerReady();
        registerTestConnectors(List.of(
                ConnectorTestConfig.icebergLocal(CATALOG, SCHEMA, icebergWarehouse().toString())));
        dataSetup.loadTpcHDataViaConnector(
                TestConnectorFactory.createIcebergConnector(icebergWarehouse()), 1);
    }

    @Test
    @DisplayName("Detach hands the reader back and resume delivers the remainder exactly once")
    void resumeAfterDetachDeliversTheRemainder() throws Exception {
        String table = createPayloadTable();
        try (var client = restClient()) {
            String sql = "SELECT id, CAST('" + PAYLOAD + "' AS VARCHAR) AS payload FROM " + table
                    + " ORDER BY id";
            long deadline = System.currentTimeMillis() + TIMEOUT.toMillis();
            var query = client.beginQuery(sql, Map.of());
            var seen = new BitSet(ROWS);
            DetachedResult authority;
            try (var cursor = client.openResult(endpoint(query, deadline), deadline)) {
                while (seen.cardinality() < ROWS / 4 && cursor.next()) {
                    seen.set(((Number) cursor.value(0)).intValue());
                }
                authority = cursor.detach();
            }
            assertThat(authority.token()).isNotBlank();
            assertThat(seen.cardinality()).isEqualTo(ROWS / 4);

            try (var resumed = client.resumeResult(authority)) {
                while (resumed.next()) {
                    int id = ((Number) resumed.value(0)).intValue();
                    assertThat(seen.get(id)).as("row %d delivered twice", id).isFalse();
                    seen.set(id);
                }
            }
            assertThat(seen.cardinality()).as("every row delivered exactly once").isEqualTo(ROWS);
            assertThat(awaitPhysicalDrain(query, deadline)).isEqualTo("FINISHED");
        } finally {
            sqlRunner.executeDdl("DROP TABLE IF EXISTS " + table);
        }
    }

    @Test
    @DisplayName("A resume authority is bound to its detach generation")
    void olderAuthorityCannotResumeALaterDetach() throws Exception {
        String table = createPayloadTable();
        try (var client = restClient()) {
            String sql = "SELECT id, CAST('" + PAYLOAD + "' AS VARCHAR) AS payload FROM " + table
                    + " ORDER BY id";
            long deadline = System.currentTimeMillis() + TIMEOUT.toMillis();
            var query = client.beginQuery(sql, Map.of());
            ResultEndpoint first = endpoint(query, deadline);
            DetachedResult superseded;
            DetachedResult current;
            try (var cursor = client.openResult(first, deadline)) {
                for (int read = 0; read < ROWS / 8 && cursor.next(); read++) {
                    cursor.value(0);
                }
                superseded = cursor.detach();
            }
            try (var resumed = client.resumeResult(superseded)) {
                for (int read = 0; read < ROWS / 8 && resumed.next(); read++) {
                    resumed.value(0);
                }
                current = resumed.detach();
            }
            assertThat(current.token()).isNotEqualTo(superseded.token());
            assertThatThrownBy(() -> client.resumeResult(superseded).close())
                    .isInstanceOf(RuntimeException.class);

            try (var reader = client.resumeResult(current)) {
                while (reader.next()) {
                    reader.value(0);
                }
            }
            assertThat(awaitPhysicalDrain(query, deadline)).isEqualTo("FINISHED");
        } finally {
            sqlRunner.executeDdl("DROP TABLE IF EXISTS " + table);
        }
    }

    private String createPayloadTable() {
        String table = CATALOG + "." + SCHEMA + ".detach_" + Long.toHexString(System.nanoTime());
        sqlRunner.executeDdl("CREATE TABLE " + table + " (id BIGINT)");
        for (int first = 0; first < ROWS; first += INSERT_BATCH) {
            sqlRunner.executeDdl("INSERT INTO " + table + " VALUES "
                    + IntStream.range(first, first + INSERT_BATCH)
                            .mapToObj(id -> "(" + id + ")")
                            .collect(Collectors.joining(",")));
        }
        return table;
    }

    private static PangrovaRestClient restClient() {
        return PangrovaRestClient.builder()
                .coordinatorHost("localhost")
                .coordinatorPort(coordinatorHttpPort())
                .bearerToken(E2E_USER_BEARER_TOKEN)
                .retryPolicy(RetryPolicy.NONE)
                .build();
    }

    private static ResultEndpoint endpoint(QueryExecution query, long deadline) {
        ResultEndpoint endpoint = query.submission().resultEndpoint();
        while (endpoint == null) {
            var status = query.awaitStatus(QueryWaitTarget.RESULT_OR_TERMINAL, deadline);
            assertThat(status.state()).isNotIn("FAILED", "CANCELLED");
            if (status.resultDisposition() == ResultDisposition.PENDING) {
                continue;
            }
            assertThat(status.resultDisposition()).isEqualTo(ResultDisposition.STREAM);
            endpoint = status.resultEndpoint();
        }
        return endpoint;
    }

    private static String awaitPhysicalDrain(QueryExecution query, long deadline) {
        var status = query.awaitStatus(QueryWaitTarget.DRAINED, deadline);
        while (!Boolean.TRUE.equals(status.drained())) {
            assertThat(status.state()).isNotEqualTo("FAILED");
            status = query.awaitStatus(QueryWaitTarget.DRAINED, deadline);
        }
        return status.state();
    }
}

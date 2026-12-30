package org.pangrova.testing.integration.e2e.lifecycle;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.QueryExecution;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Exercises signed HTTP visibility, selected snapshots, masking and physical query drain. */
class ReadCompletionE2ETest extends SqlE2ETestBase {
    private static final String CATALOG = "read_budget_iceberg";
    private static final String SCHEMA = "default";
    private static final String QUALIFIED_SCHEMA = CATALOG + "." + SCHEMA + ".";
    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(ConnectorTestConfig.icebergLocal(CATALOG, SCHEMA,
                icebergWarehouse().resolveSibling("read-budget-iceberg-warehouse").toString(),
                Map.of("type", "jdbc", "uri", pgJdbcUrl(), "jdbc.user", pgUsername(),
                        "jdbc.password", pgPassword(), "jdbc.schema-version", "V1")));
    }

    @Test
    void readCompletionRetainsTheExactAuthenticatedAttempt() throws Exception {
        String queryId;
        try (var client = PangrovaRestClient.builder().coordinatorHost("localhost")
                .coordinatorPort(coordinatorHttpPort()).bearerToken(E2E_USER_BEARER_TOKEN)
                .retryPolicy(RetryPolicy.NONE).build()) {
            long deadline = System.currentTimeMillis() + Duration.ofSeconds(30).toMillis();
            var execution = client.beginQuery("SELECT CAST(42 AS BIGINT) AS answer", Map.of());
            queryId = execution.submission().queryId();
            var endpoint = execution.submission().resultEndpoint();
            while (endpoint == null) {
                var status = execution.awaitStatus(QueryWaitTarget.RESULT_OR_TERMINAL, deadline);
                assertThat(status.state()).isNotIn("FAILED", "CANCELLED");
                if (status.resultDisposition() == org.pangrova.common.enums.ResultDisposition.PENDING) {
                    continue;
                }
                assertThat(status.resultDisposition())
                        .isEqualTo(org.pangrova.common.enums.ResultDisposition.STREAM);
                endpoint = status.resultEndpoint();
            }
            try (var cursor = client.openResult(endpoint, deadline)) {
                assertThat(cursor.next()).isTrue();
                assertThat(((Number) cursor.value(0)).longValue()).isEqualTo(42L);
                assertThat(cursor.next()).isFalse();
            }
            awaitSuccessfulDrain(execution, deadline);
        }
        assertExactAttemptProfile(queryId);
        assertProfileIsScopedToTheSubmittingPrincipal(queryId);
        assertQueryLifecycleIsScopedToTheSubmittingPrincipal(queryId);
    }

    @Test
    void warmReadsKeepPointAndJoinResults() {
        String left = QUALIFIED_SCHEMA + "publication_budget_left";
        String right = QUALIFIED_SCHEMA + "publication_budget_right";
        sqlRunner.executeDdl("CREATE TABLE " + left + " (id BIGINT)");
        sqlRunner.executeDdl("CREATE TABLE " + right + " (id BIGINT)");
        sqlRunner.execute("INSERT INTO " + left + " VALUES (42)");
        sqlRunner.execute("INSERT INTO " + right + " VALUES (42)");
        String point = "SELECT id FROM " + left + " WHERE id = 42";
        sqlRunner.execute(point);

        for (String sql : List.of(point, point,
                "SELECT a.id FROM " + left + " a JOIN " + left + " b ON a.id = b.id",
                "SELECT a.id FROM " + left + " a JOIN " + right + " b ON a.id = b.id")) {
            assertThat(sqlRunner.execute(sql)).extracting(row -> row.getLong("id")).containsExactly(42L);
        }

    }

    @Test
    void managedReadMasksTaggedValues() {
        String table = QUALIFIED_SCHEMA + "read_admission_database_budget";
        sqlRunner.executeDdl("CREATE TABLE " + table + " (id BIGINT, email VARCHAR)");
        sqlRunner.execute("INSERT INTO " + table + " VALUES (42, 'alice@example.com')");
        sqlRunner.executeDdl("ALTER TABLE " + table + " ALTER COLUMN email SET TAG pii_type = 'PII_EMAIL'");

        var rows = sqlRunner.execute("SELECT id, email FROM " + table + " WHERE id = 42");
        assertThat(rows).extracting(row -> row.getLong("id")).containsExactly(42L);
        assertThat(rows).extracting(row -> row.getString("email")).containsExactly("***@***");
    }

    @Test
    void managedJoinMasksAllTablesAndAliases() {
        String name = QUALIFIED_SCHEMA + "policy_reads_";
        int tables = 4;
        for (int index = 0; index < tables; index++) {
            String table = name + index;
            sqlRunner.executeDdl("CREATE TABLE " + table + " (id BIGINT, email VARCHAR)");
            sqlRunner.execute("INSERT INTO " + table + " VALUES (" + index + ", 'alice@example.com')");
            sqlRunner.executeDdl("ALTER TABLE " + table + " ALTER COLUMN email SET TAG pii_type = 'PII_EMAIL'");
        }
        var projection = new java.util.StringJoiner(", ");
        var from = new java.util.StringJoiner(" CROSS JOIN ");
        for (int index = 0; index < tables; index++) {
            String alias = "p" + index;
            projection.add(alias + ".id AS id_" + index).add(alias + ".email AS email_" + index);
            from.add(name + index + " " + alias);
        }
        projection.add("q.id AS id_alias").add("q.email AS email_alias");
        from.add(name + "0 q");

        var existingQueries = new java.util.HashSet<>(queryManager.getStateMachines().keySet());
        var rows = sqlRunner.execute("SELECT " + projection + " FROM " + from);
        assertThat(rows).singleElement().satisfies(row -> {
            for (int index = 0; index < tables; index++) {
                assertThat(row.getLong("id_" + index)).isEqualTo((long) index);
                assertThat(row.getString("email_" + index)).isEqualTo("***@***");
            }
            assertThat(row.getLong("id_alias")).isZero();
            assertThat(row.getString("email_alias")).isEqualTo("***@***");
        });
        var issued = new java.util.HashSet<>(queryManager.getStateMachines().keySet());
        issued.removeAll(existingQueries);
        assertThat(issued).hasSize(1);
        String queryId = issued.iterator().next();
        org.awaitility.Awaitility.await("batched-policy query drained").atMost(Duration.ofSeconds(30))
                .ignoreExceptionsInstanceOf(IllegalStateException.class).untilAsserted(() -> {
                    taskTracker.requireQueryExecutionDrained(queryId);
                    assertThat(queryManager.getStateMachines().get(queryId).physicalCleanupApplied()).isTrue();
                });
    }

    @Test
    void exactNamedVersionSharesTableDiscoveryWithReadBinding() {
        String table = QUALIFIED_SCHEMA + "named_version_database_budget";
        sqlRunner.executeDdl("CREATE TABLE " + table + " (id BIGINT)");
        sqlRunner.execute("INSERT INTO " + table + " VALUES (42)");
        sqlRunner.executeDdl("ALTER TABLE " + table + " CREATE TAG pinned");
        sqlRunner.execute("INSERT INTO " + table + " VALUES (43)");

        String named = table + " VERSION AS OF TAG 'pinned'";
        assertThat(sqlRunner.execute("SELECT id FROM " + named))
                .extracting(row -> row.getLong("id")).containsExactly(42L);

        assertThat(sqlRunner.execute("SELECT a.id AS left_id, b.id AS right_id FROM " + named
                + " a CROSS JOIN " + named + " b")).singleElement().satisfies(row -> {
                    assertThat(row.getLong("left_id")).isEqualTo(42L);
                    assertThat(row.getLong("right_id")).isEqualTo(42L);
                });
        assertThat(sqlRunner.execute("SELECT id FROM " + CATALOG
                + ".DEFAULT.NAMED_VERSION_DATABASE_BUDGET VERSION AS OF TAG 'pinned'"))
                .extracting(row -> row.getLong("id")).containsExactly(42L);
        assertThatThrownBy(() -> sqlRunner.execute("SELECT id FROM " + table + " VERSION AS OF TAG 'missing'"))
                .hasMessageContaining("Selected source ref is unavailable: missing");
    }

    @Test
    void qualifiedSourceResolvesWithoutLookingUpItsCatalogNameAsATable() {
        String table = QUALIFIED_SCHEMA + "qualified_read_database_budget";
        String sameNameAsCatalog = QUALIFIED_SCHEMA + CATALOG;
        sqlRunner.executeDdl("CREATE TABLE " + table + " (id BIGINT)");
        sqlRunner.executeDdl("CREATE TABLE " + sameNameAsCatalog + " (id BIGINT)");
        sqlRunner.execute("INSERT INTO " + table + " VALUES (42)");
        sqlRunner.execute("INSERT INTO " + sameNameAsCatalog + " VALUES (7)");

        assertThat(sqlRunner.execute("SELECT id FROM " + table))
                .extracting(row -> row.getLong("id")).containsExactly(42L);
        assertThat(sqlRunner.execute("SELECT id FROM " + CATALOG))
                .extracting(row -> row.getLong("id")).containsExactly(7L);
        assertThat(sqlRunner.execute("SELECT id FROM \"%s\".\"%s\".\"qualified_read_database_budget\""
                .formatted(CATALOG, SCHEMA)))
                .extracting(row -> row.getLong("id")).containsExactly(42L);
        assertThat(sqlRunner.execute("SELECT qualified.id AS qualified_id, local_table.id AS local_id FROM "
                + table + " AS qualified CROSS JOIN " + CATALOG + " AS local_table"))
                .singleElement().satisfies(row -> {
                    assertThat(row.getLong("qualified_id")).isEqualTo(42L);
                    assertThat(row.getLong("local_id")).isEqualTo(7L);
                });
    }

    @Test
    void publicInsertPublishesWithoutLookingForAnInternalMaterializationAttempt() {
        String table = QUALIFIED_SCHEMA + "completion_database_budget";
        try (var client = PangrovaRestClient.builder().coordinatorHost("localhost")
                .coordinatorPort(coordinatorHttpPort()).bearerToken(E2E_USER_BEARER_TOKEN)
                .retryPolicy(RetryPolicy.NONE).build()) {
            long deadline = System.currentTimeMillis() + Duration.ofSeconds(30).toMillis();
            awaitSuccessfulDrain(client.beginQuery("CREATE TABLE " + table + " (id BIGINT)", Map.of()), deadline);
            var execution = client.beginQuery("INSERT INTO " + table + " VALUES (7)",
                    Map.of("pangrova.materialization.internal-execution", "true"));
            awaitSuccessfulDrain(execution, deadline);
        }
        assertThat(sqlRunner.execute("SELECT id FROM " + table)).extracting(row -> row.getLong("id"))
                .containsExactly(7L);
    }

    private static void awaitSuccessfulDrain(QueryExecution execution, long deadline) {
        var status = execution.awaitStatus(QueryWaitTarget.DRAINED, deadline);
        while (!Boolean.TRUE.equals(status.drained())) {
            assertThat(status.state()).isNotIn("FAILED", "CANCELLED");
            status = execution.awaitStatus(QueryWaitTarget.DRAINED, deadline);
        }
        assertThat(status.state()).isEqualTo("FINISHED");
    }

    private static void assertProfileIsScopedToTheSubmittingPrincipal(String queryId) throws Exception {
        var http = HttpClient.newHttpClient();
        String base = "http://localhost:" + coordinatorHttpPort();
        for (String route : java.util.List.of("/v1/query/profile/" + queryId + "/json",
                "/v1/query/profile/" + queryId + "/json?history=true",
                "/api/queries/" + queryId + "/profile")) {
            var request = java.net.http.HttpRequest.newBuilder(URI.create(base + route))
                    .header("Authorization", "Bearer " + E2E_SECOND_USER_BEARER_TOKEN).GET().build();
            var response = http.send(request, HttpResponse.BodyHandlers.discarding());
            assertThat(response.statusCode()).isEqualTo(404);
        }
    }

    private static void assertQueryLifecycleIsScopedToTheSubmittingPrincipal(String queryId) throws Exception {
        var http = HttpClient.newHttpClient();
        String query = "http://localhost:" + coordinatorHttpPort() + "/v1/query/" + queryId;
        String bearer = "Bearer " + E2E_SECOND_USER_BEARER_TOKEN;
        for (String path : java.util.List.of("/state", "/state?afterVersion=0&waitMs=0")) {
            var state = java.net.http.HttpRequest.newBuilder(URI.create(query + path))
                    .header("Authorization", bearer).GET().build();
            assertThat(http.send(state, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(404);
        }
        var cancel = java.net.http.HttpRequest.newBuilder(URI.create(query + "/cancel"))
                .header("Authorization", bearer).POST(java.net.http.HttpRequest.BodyPublishers.noBody()).build();
        assertThat(http.send(cancel, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(404);
        var state = http.send(authenticatedHttpRequest(URI.create(query + "/state")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(state.statusCode()).isEqualTo(200);
        assertThat(JsonMapperFactory.shared().readTree(state.body()).path("state").asText()).isEqualTo("FINISHED");
    }

    private static void assertExactAttemptProfile(String queryId) {
        var uri = URI.create("http://localhost:" + coordinatorHttpPort() + "/v1/query/profile/" + queryId + "/json");
        var http = HttpClient.newHttpClient();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            var response = http.send(authenticatedHttpRequest(uri).GET().build(), HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(200);
            var body = JsonMapperFactory.shared().readTree(response.body());
            assertThat(body.path("queryId").asText()).isEqualTo(queryId);
            assertThat(body.path("telemetryAvailable").asBoolean()).isTrue();
            assertThat(body.path("attempts").size()).isPositive();
            for (var attempt : body.path("attempts")) {
                assertThat(attempt.path("taskId").asText()).isNotBlank();
                assertThat(attempt.path("workerId").asText()).isNotBlank();
                assertThat(attempt.path("planEpoch").asLong()).isPositive();
                assertThat(attempt.path("operators").size()).isPositive();
            }
            var graph = body.path("executionGraph");
            assertThat(graph.path("stages").size()).isOne();
            assertThat(graph.path("exchanges").size()).isZero();
            assertThat(java.util.stream.StreamSupport.stream(graph.path("transitions").spliterator(), false)
                    .map(transition -> transition.path("state").asText()))
                    .containsSubsequence("SCHEDULING", "RUNNING", "FLUSHING", "FINISHED");
            assertThat(body.has("operatorTree")).isFalse();
            assertThat(body.path("timing").has("ioWaitMs")).isFalse();
        });
    }

    @Test
    void versionedStatisticsPreserveResultsForRepeatedAndDistinctManagedSources() {
        String left = QUALIFIED_SCHEMA + "statistics_budget_l";
        String right = QUALIFIED_SCHEMA + "statistics_budget_r";
        for (String table : List.of(left, right)) {
            sqlRunner.executeDdl("CREATE TABLE " + table + " (id BIGINT, score BIGINT)");
            sqlRunner.execute("INSERT INTO " + table + " VALUES (1, 11), (2, 12)");
        }
        String point = "SELECT id, score FROM " + left + " WHERE id = 1";
        String join = "SELECT l.id, l.score FROM " + left + " l JOIN " + right + " r ON r.id = l.id "
                + "JOIN " + left + " repeated ON repeated.id = l.id WHERE l.id = 1";
        collectStatisticsReads("no_persisted_statistics", point, join);
        for (String table : List.of(left, right)) {
            assertThat(sqlRunner.execute("ANALYZE TABLE " + table)).singleElement()
                    .satisfies(result -> assertThat(result.getLong("row_count")).isEqualTo(2L));
        }
        collectStatisticsReads("analyzed", point, join);
        sqlRunner.execute("INSERT INTO " + left + " VALUES (3, 13)");
        collectStatisticsReads("one_table_advanced", point, join);
    }

    private void collectStatisticsReads(String scenario, String point, String join) {
        for (String query : List.of(point, join)) {
            var existing = new java.util.HashSet<>(queryManager.getStateMachines().keySet());
            assertThat(sqlRunner.execute(query)).singleElement().satisfies(result -> {
                assertThat(result.getLong("id")).isOne();
                assertThat(result.getLong("score")).isEqualTo(11L);
            });
            var issued = new java.util.HashSet<>(queryManager.getStateMachines().keySet());
            issued.removeAll(existing);
            assertThat(issued).hasSize(1);
            String queryId = issued.iterator().next();
            await().atMost(Duration.ofSeconds(30)).ignoreExceptionsInstanceOf(IllegalStateException.class)
                    .untilAsserted(() -> {
                        taskTracker.requireQueryExecutionDrained(queryId);
                        assertThat(queryManager.getStateMachines().get(queryId).physicalCleanupApplied()).isTrue();
                    });
        }
    }
}

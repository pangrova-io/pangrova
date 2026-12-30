package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.client.query.SqlSessionRevisionResponse;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.transport.client.FlightResultFetcher;
import org.pangrova.transport.client.ResultCursor;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.bearer;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.execute;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.post;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.readState;

/** Confirm that definition admission never publishes a generation before native refresh. */
record LiveMaterializationSql(HttpClient client, String root, String member, String outsider,
        SqlSessionRevisionResponse session) {
    private static final String VIEW = "lake.sales.order_refresh";
    private static final String REFRESH = "REFRESH MATERIALIZED VIEW " + VIEW;
    private static final String HISTORY = "SHOW MATERIALIZATION REFRESH HISTORY";
    private static final String NAME = "lake.sales.order_projection";
    private static final String CREATE = "CREATE DYNAMIC TABLE " + NAME + " AS SELECT id FROM lake.sales.orders";
    private static final String DIRECTORY = "SHOW MATERIALIZATIONS";
    private static final String SHOW = "SHOW DYNAMIC TABLES";
    private static final String DESCRIBE = "DESCRIBE DYNAMIC TABLE " + NAME;

    static void verify(SignedOidcIssuer issuer, int port, Path directory, boolean restart) throws Exception {
        var client = HttpClient.newHttpClient();
        var root = "http://127.0.0.1:" + port + "/v1/";
        var uri = URI.create(root + "sql-sessions");
        String who = issuer.token("pangrova", true, "lake-owner");
        var opened = JsonMapperFactory.shared().readValue(execute(client,
                bearer(post(uri, "materialization-session-" + restart), who), 200), SqlSessionRevisionResponse.class);
        var sql = new LiveMaterializationSql(client, root, who, issuer.token("pangrova", true, "lake-owne"), opened);
        if (LiveMetaQueryHost.MATERIALIZATION_REFRESH) {
            sql.verifyRefresh(directory, restart);
        } else if (!restart) {
            sql.run("create", CREATE);
            sql.run("duplicate", CREATE);
            sql.run("drop", "DROP DYNAMIC TABLE " + NAME);
            sql.run("replace", CREATE);
            sql.run("suspend", "ALTER DYNAMIC TABLE " + NAME + " SUSPEND");
        } else {
            sql.run("unpublished", DESCRIBE);
            assertEquals("SUSPENDED/1", sql.run("restart", DIRECTORY));
            sql.run("resume", "ALTER DYNAMIC TABLE " + NAME + " RESUME");
            sql.run("unreadable", SHOW);
            assertEquals("CREATING/2", sql.run("resumed", DIRECTORY));
            sql.run("retire", "DROP DYNAMIC TABLE " + NAME);
            sql.run("missing", DESCRIBE);
            sql.run("empty", DIRECTORY);
        }
        execute(client, bearer(HttpRequest.newBuilder(URI.create(uri + "/" + opened.sessionId())).DELETE(), who), 204);
    }

    private void verifyRefresh(Path directory, boolean restart) throws Exception {
        var saved = directory.resolve("refresh-query");
        if (!restart) {
            run("declare", "CREATE MATERIALIZED VIEW " + VIEW
                    + " REFRESH_MODE = SNAPSHOT AS SELECT * FROM lake.sales.orders");
            assertEquals("", run("no-attempt", HISTORY + " FOR " + VIEW));
            Files.writeString(saved, run("refresh", REFRESH));
        }
        String execution = Files.readString(saved);
        String generation = Sha256Digests.sha256Hex(execution).substring(0, 32);
        String observed = run(restart ? "recovered" : "published", "DESCRIBE MATERIALIZED VIEW " + VIEW);
        assertEquals(generation, java.util.UUID.fromString(observed).toString().replace("-", ""));
        String history = restart ? run("recovered-history", HISTORY) : run("history", HISTORY + " FOR " + VIEW);
        assertEquals(observed, history);
        System.out.println("PASS published generation matches refresh " + execution + " restart=" + restart);
    }

    private String run(String key, String statement) throws Exception {
        var json = JsonMapperFactory.shared();
        String query = root + "query/";
        var request = HttpRequest.newBuilder(URI.create(query + "submit")).header("Idempotency-Key", "materialization-" + key)
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(
                        json.writeValueAsString(Map.of("query", statement, "sql_session",
                                Map.of("session_id", session.sessionId(), "revision", session.revision())))));
        execute(client, request.copy(), 401);
        execute(client, bearer(request.copy(), outsider), 403);
        var original = bearer(request, member);
        var accepted = json.readValue(execute(client, original, 200), SubmitQueryResponse.class);
        String path = query + accepted.queryId() + "/state";
        String wait = path + "?afterVersion=0&waitMs=5000&until=RESULT_OR_TERMINAL";
        var ready = await().pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(250))
                .atMost(Duration.ofSeconds(20)).until(() -> readState(client, wait, member),
                        state -> state.resultEndpoint() != null || state.error() != null || state.drained());
        System.out.println("MATERIALIZATION " + key + " anonymous=401 outsider=403 query=" + accepted.queryId()
                + " state=" + ready.state() + " error=" + ready.error());
        boolean failure = key.equals("duplicate") || statement.equals(DESCRIBE);
        String result = "";
        if (failure) {
            assertThat(ready.error()).isNotNull();
            var error = key.equals("duplicate") ? PangrovaErrorCode.METADATA_METASTORE_ERROR
                    : PangrovaErrorCode.MATERIALIZATION_OBJECT_NOT_FOUND;
            assertEquals(error.getCode(), ready.error().errorCode());
            assertThat(ready.resultEndpoint()).isNull();
            assertEquals("FAILED", ready.state());
        } else if (statement.equals(REFRESH)) {
            assertThat(ready.error()).isNull();
            assertEquals("FINISHED", ready.state());
            assertThat(ready.resultEndpoint()).isNull();
            assertEquals(5L, ready.stats().rowsWritten().longValue());
            result = accepted.queryId();
        } else {
            assertThat(ready.error()).isNull();
            assertThat(ready.resultEndpoint()).isNotNull();
            try (var fetcher = new FlightResultFetcher();
                    var cursor = fetcher.open(ready.resultEndpoint(), System.currentTimeMillis() + 10_000)) {
                result = verifyRow(key, statement, cursor);
                assertThat(cursor.next()).isFalse();
            }
        }
        String drain = path + "?afterVersion=0&waitMs=5000&until=DRAINED";
        await().pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(250)).atMost(Duration.ofSeconds(20))
                .until(() -> Boolean.TRUE.equals(readState(client, drain, member).drained()));
        assertEquals(failure ? "FAILED" : "FINISHED", readState(client, path, member).state());
        assertEquals(accepted, json.readValue(execute(client, original, 200), SubmitQueryResponse.class));
        return result;
    }

    private static String verifyRow(String key, String statement, ResultCursor cursor) {
        if (statement.equals(SHOW) || key.equals("empty") || key.equals("no-attempt")) return "";
        assertThat(cursor.next()).isTrue();
        if (statement.equals(HISTORY) || statement.equals(HISTORY + " FOR " + VIEW)) {
            assertEquals(VIEW, cursor.value(1).toString());
            assertEquals("FULL", cursor.value(2).toString());
            assertEquals("MANUAL", cursor.value(3).toString());
            assertEquals("PUBLISHED", cursor.value(4).toString());
            assertEquals("", cursor.value(5).toString());
            assertEquals("1", cursor.value(6).toString());
            assertEquals("lake-owner", cursor.value(7).toString());
            assertEquals("lake-owner", cursor.value(8).toString());
            var created = Instant.parse(cursor.value(9).toString());
            var updated = Instant.parse(cursor.value(10).toString());
            assertThat(updated).isAfterOrEqualTo(created);
            return cursor.value(0).toString();
        }
        if (statement.equals("DESCRIBE MATERIALIZED VIEW " + VIEW)) {
            assertEquals(VIEW, cursor.value(0).toString());
            assertEquals("tenant-a", cursor.value(1).toString());
            assertEquals("MATERIALIZED_VIEW", cursor.value(2).toString());
            assertEquals("ACTIVE", cursor.value(3).toString());
            assertEquals("1", cursor.value(4).toString());
            assertEquals("1", cursor.value(18).toString());
            assertEquals("FULL", cursor.value(19).toString());
            assertThat(cursor.value(21)).isNotNull();
            assertEquals("true", cursor.value(22).toString());
            return cursor.value(17).toString();
        }
        if (statement.equals(DIRECTORY)) {
            assertEquals(NAME, cursor.value(0).toString());
            assertEquals("tenant-a", cursor.value(1).toString());
            assertEquals("DYNAMIC_TABLE", cursor.value(2).toString());
            assertThat(cursor.value(17)).isNull();
            assertEquals("false", cursor.value(22).toString());
            return cursor.value(3).toString() + "/" + cursor.value(4);
        }
        assertThat(cursor.value(0).toString()).startsWith(key.equals("declare") ? VIEW : NAME);
        return "";
    }
}

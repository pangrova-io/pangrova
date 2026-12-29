package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.client.query.SqlSessionRevisionResponse;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.transport.client.FlightResultFetcher;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.file.Path;
import java.time.Duration;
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
    private static final String NAME = "lake.sales.order_projection";
    private static final String CREATE = "CREATE DYNAMIC TABLE " + NAME + " AS SELECT id FROM lake.sales.orders";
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
        if (!restart) {
            sql.run("create", CREATE);
            sql.run("duplicate", CREATE);
            sql.run("drop", "DROP DYNAMIC TABLE " + NAME);
            sql.run("replace", CREATE);
            sql.run("suspend", "ALTER DYNAMIC TABLE " + NAME + " SUSPEND");
        } else {
            assertEquals("SUSPENDED/1", sql.run("restart", DESCRIBE));
            sql.run("resume", "ALTER DYNAMIC TABLE " + NAME + " RESUME");
            assertEquals("CREATING/2", sql.run("resumed", SHOW));
            sql.run("retire", "DROP DYNAMIC TABLE " + NAME);
            sql.run("missing", DESCRIBE);
        }
        execute(client, bearer(HttpRequest.newBuilder(URI.create(uri + "/" + opened.sessionId())).DELETE(), who), 204);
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
        boolean failure = key.equals("duplicate") || key.equals("missing");
        String result = "";
        if (failure) {
            assertThat(ready.error()).isNotNull();
            var error = key.equals("duplicate") ? PangrovaErrorCode.METADATA_METASTORE_ERROR
                    : PangrovaErrorCode.MATERIALIZATION_OBJECT_NOT_FOUND;
            assertEquals(error.getCode(), ready.error().errorCode());
            assertThat(ready.resultEndpoint()).isNull();
            assertEquals("FAILED", ready.state());
        } else {
            assertThat(ready.error()).isNull();
            assertThat(ready.resultEndpoint()).isNotNull();
            try (var fetcher = new FlightResultFetcher();
                    var cursor = fetcher.open(ready.resultEndpoint(), System.currentTimeMillis() + 10_000)) {
                assertThat(cursor.next()).isTrue();
                if (statement.equals(SHOW) || statement.equals(DESCRIBE)) {
                    assertEquals(NAME, cursor.value(0).toString());
                    assertEquals("tenant-a", cursor.value(1).toString());
                    assertEquals("DYNAMIC_TABLE", cursor.value(2).toString());
                    assertThat(cursor.value(17)).isNull();
                    assertEquals("false", cursor.value(22).toString());
                    result = cursor.value(3).toString() + "/" + cursor.value(4);
                } else {
                    assertThat(cursor.value(0).toString()).startsWith(NAME);
                }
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
}

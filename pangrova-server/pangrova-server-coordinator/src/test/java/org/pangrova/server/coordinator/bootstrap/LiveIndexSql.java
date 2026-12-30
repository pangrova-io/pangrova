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
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.bearer;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.execute;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.post;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.readState;

/** Confirm index declaration identity, rebuild generation, isolation and original request replay over SQL. */
record LiveIndexSql(HttpClient client, String root, String member, String outsider, SqlSessionRevisionResponse session) {
    private static final String CREATE = "CREATE INDEX by_id ON lake.sales.orders (id) USING BTREE";
    private static final String SHOW = "SHOW INDEXES ON lake.sales.orders";
    private static final String STATUS = "SHOW INDEXES FROM lake.sales.orders WITH STATUS";
    private static final String REBUILD = "ALTER INDEX by_id ON lake.sales.orders REBUILD";
    private static final String DROP = "DROP INDEX by_id ON lake.sales.orders";

    static void verify(SignedOidcIssuer issuer, int port, Path directory, boolean restart) throws Exception {
        var client = HttpClient.newHttpClient();
        var root = "http://127.0.0.1:" + port + "/v1/";
        var uri = URI.create(root + "sql-sessions");
        String who = issuer.token("pangrova", true, "lake-owner");
        var opened = JsonMapperFactory.shared().readValue(execute(client,
                bearer(post(uri, "index-session-" + restart), who), 200), SqlSessionRevisionResponse.class);
        var sql = new LiveIndexSql(client, root, who, issuer.token("pangrova", true, "lake-owne"), opened);
        var original = directory.resolve("index-id");
        var head = directory.resolve("index-snapshot");
        if (!restart) {
            String id = sql.run("create", CREATE);
            assertEquals(id, sql.run("existing", CREATE.replace("CREATE INDEX ", "CREATE INDEX IF NOT EXISTS ")));
            sql.run("duplicate", CREATE);
            var show = sql.run("show", SHOW);
            assertThat(show).startsWith(id + "/0/");
            String snapshot = show.split("/")[2];
            assertEquals(id, sql.run("rebuild", REBUILD));
            assertEquals(id + "/1/" + snapshot, sql.run("rebuilt", STATUS));
            Files.writeString(original, id);
            Files.writeString(head, snapshot);
        } else {
            String id = Files.readString(original);
            String snapshot = Files.readString(head);
            assertEquals(id + "/1/" + snapshot, sql.run("restart", SHOW));
            sql.run("drop", DROP);
            sql.run("missing", DROP);
            String replacement = sql.run("replace", CREATE);
            assertThat(replacement).isNotEqualTo(id);
            assertEquals(replacement + "/0/" + snapshot, sql.run("replacement", SHOW));
        }
        execute(client, bearer(HttpRequest.newBuilder(URI.create(uri + "/" + opened.sessionId())).DELETE(), who), 204);
    }

    private String run(String key, String statement) throws Exception {
        var json = JsonMapperFactory.shared();
        String query = root + "query/";
        var request = HttpRequest.newBuilder(URI.create(query + "submit")).header("Idempotency-Key", "index-" + key)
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
        System.out.println("INDEX " + key + " anonymous=401 outsider=403 query=" + accepted.queryId()
                + " state=" + ready.state() + " error=" + ready.error());
        boolean failure = key.equals("duplicate") || key.equals("missing");
        String result = "";
        if (failure) {
            assertThat(ready.error()).isNotNull();
            var expected = key.equals("duplicate") ? PangrovaErrorCode.METADATA_INDEX_ALREADY_EXISTS
                    : PangrovaErrorCode.METADATA_INDEX_NOT_FOUND;
            assertEquals(expected.getCode(), ready.error().errorCode());
            assertThat(ready.resultEndpoint()).isNull();
            assertEquals("FAILED", ready.state());
        } else {
            assertThat(ready.error()).isNull();
            if (ready.resultEndpoint() != null) {
                try (var fetcher = new FlightResultFetcher();
                        var cursor = fetcher.open(ready.resultEndpoint(), System.currentTimeMillis() + 10_000)) {
                    if (statement.equals(SHOW) || statement.equals(STATUS)) {
                        assertThat(cursor.next()).isTrue();
                        assertEquals("by_id", cursor.value(0).toString());
                        assertEquals("BTREE", cursor.value(1).toString());
                        assertEquals("id", cursor.value(2).toString());
                        assertEquals("BUILDING", cursor.value(3).toString());
                        if (statement.equals(STATUS)) {
                            assertThat(cursor.columns()).hasSize(23);
                            assertEquals("RESTRICTED", cursor.value(17).toString());
                            assertEquals("UNKNOWN", cursor.value(18).toString());
                            assertThat(cursor.value(14)).isNull();
                            assertThat(cursor.value(22)).isNull();
                        }
                        result = UUID.fromString(cursor.value(8).toString()) + "/" + cursor.value(9)
                                + "/" + cursor.value(10);
                    } else if (!statement.equals(DROP)) {
                        assertThat(cursor.next()).isTrue();
                        result = UUID.fromString(cursor.value(0).toString()).toString();
                        assertEquals("BUILDING", cursor.value(1).toString());
                    }
                    assertThat(cursor.next()).isFalse();
                }
            }
            if (!statement.equals(DROP)) assertThat(result).isNotEmpty();
        }
        String drain = path + "?afterVersion=0&waitMs=5000&until=DRAINED";
        await().pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(250)).atMost(Duration.ofSeconds(20))
                .until(() -> Boolean.TRUE.equals(readState(client, drain, member).drained()));
        assertEquals(failure ? "FAILED" : "FINISHED", readState(client, path, member).state());
        assertEquals(accepted, json.readValue(execute(client, original, 200), SubmitQueryResponse.class));
        return result;
    }
}

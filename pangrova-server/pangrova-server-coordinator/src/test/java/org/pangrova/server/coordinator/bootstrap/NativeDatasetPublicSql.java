package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.client.enums.QueryLifecycleState;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.query.SqlSessionOpenRequest;
import org.pangrova.common.client.query.SqlSessionRevisionResponse;
import org.pangrova.common.client.query.SqlSessionSelection;
import org.pangrova.common.client.query.SubmitQueryRequest;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Real foreground REST session; each retry repeats the identical authenticated submission. */
final class NativeDatasetPublicSql implements AutoCloseable {
    private final MetaOrdinaryFixture live;
    private final HttpClient http =
            HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(5))
                    .followRedirects(HttpClient.Redirect.NEVER)
                    .build();
    private final SqlSessionSelection session;
    private final String bearer;
    private boolean closed;

    NativeDatasetPublicSql(MetaOrdinaryFixture live) throws Exception {
        this.live = live;
        this.bearer = live.aliceBearer();
        var opened =
                post(
                        "/v1/sql-sessions",
                        UUID.randomUUID().toString(),
                        new SqlSessionOpenRequest(Map.of(), Duration.ofMinutes(10).toMillis()),
                        SqlSessionRevisionResponse.class);
        if (opened.revision() != 0 || !opened.properties().isEmpty())
            throw new IOException("Not an original SQL session");
        this.session = new SqlSessionSelection(opened.sessionId(), 0);
    }

    /**
     * A client that loses its initial response must reattach by original idempotency key, not
     * resubmit new work.
     */
    void dropOriginalReply(String sql, String key) throws Exception {
        var body =
                JsonMapperFactory.shared()
                        .writeValueAsBytes(new SubmitQueryRequest(sql, Map.of(), session));
        var request =
                request("/v1/query/submit")
                        .header("Idempotency-Key", key)
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                        .build();
        var reply = http.send(request, HttpResponse.BodyHandlers.ofInputStream());
        try (var ignored = reply.body()) {
            if (reply.statusCode() != 200)
                throw new IOException("Original SQL admission failed: " + reply.statusCode());
            // Deliberately consume no submission receipt or query id.
        }
    }

    void rejectAnonymous(String sql, String key) throws Exception {
        var body =
                JsonMapperFactory.shared()
                        .writeValueAsBytes(new SubmitQueryRequest(sql, Map.of(), session));
        var noLogin =
                HttpRequest.newBuilder(
                                URI.create(
                                        "http://127.0.0.1:" + live.httpPort() + "/v1/query/submit"))
                        .timeout(Duration.ofSeconds(10))
                        .header("Content-Type", "application/json")
                        .header("Idempotency-Key", key)
                        .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                        .build();
        var reply = http.send(noLogin, HttpResponse.BodyHandlers.discarding());
        if (reply.statusCode() != 401)
            throw new IOException(
                    "SQL admission did not deny missing credentials: " + reply.statusCode());
    }

    String command(String sql, String key) throws Exception {
        return command(sql, key, false);
    }

    String expectFailed(String sql, String key) throws Exception {
        return command(sql, key, true);
    }

    private String command(String sql, String key, boolean expectFailure) throws Exception {
        var result =
                post(
                        "/v1/query/submit",
                        key,
                        new SubmitQueryRequest(sql, Map.of(), session),
                        SubmitQueryResponse.class);
        var id = UUID.fromString(result.queryId()).toString();
        if (!id.equals(result.queryId())) throw new IOException("Invalid query identity");
        long start = System.nanoTime();
        while (System.nanoTime() - start < Duration.ofMinutes(2).toNanos()) {
            var next =
                    send(
                            request("/v1/query/" + id + "/state").GET().build(),
                            200,
                            QueryStatusResponse.class);
            if (!id.equals(next.queryId())) throw new IOException("Query owner changed");
            var state = QueryLifecycleState.require(next.state());
            if (state == QueryLifecycleState.FAILED && expectFailure) return id;
            if (state == QueryLifecycleState.FINISHED && Boolean.TRUE.equals(next.drained())) {
                if (expectFailure)
                    throw new AssertionError("Unsealed Native PREPARE unexpectedly published");
                return id;
            }
            if (state.unsuccessful())
                throw new IOException("Original SQL " + id + " ended " + state);
            TimeUnit.MILLISECONDS.sleep(80);
        }
        throw new IOException("Original SQL did not finish and drain: " + id);
    }

    private HttpRequest.Builder request(String path) throws Exception {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + live.httpPort() + path))
                .timeout(Duration.ofSeconds(30))
                .header("Authorization", "Bearer " + bearer)
                .header("Accept", "application/json");
    }

    private <T> T post(String path, String key, Object body, Class<T> type) throws Exception {
        return send(
                request(path)
                        .header("Idempotency-Key", key)
                        .header("Content-Type", "application/json")
                        .POST(
                                HttpRequest.BodyPublishers.ofByteArray(
                                        JsonMapperFactory.shared().writeValueAsBytes(body)))
                        .build(),
                200,
                type);
    }

    private <T> T send(HttpRequest request, int expected, Class<T> type)
            throws IOException, InterruptedException {
        var response = http.send(request, HttpResponse.BodyHandlers.ofInputStream());
        try (var body = response.body()) {
            if (response.statusCode() != expected)
                throw new IOException("Unexpected SQL status " + response.statusCode());
            byte[] bytes = body.readNBytes(256 * 1024 + 1);
            if (bytes.length > 256 * 1024) throw new IOException("Oversized SQL response");
            return type == Void.class ? null : JsonMapperFactory.shared().readValue(bytes, type);
        }
    }

    @Override
    public void close() throws Exception {
        if (closed) return;
        send(request("/v1/sql-sessions/" + session.sessionId()).DELETE().build(), 204, Void.class);
        closed = true;
    }
}

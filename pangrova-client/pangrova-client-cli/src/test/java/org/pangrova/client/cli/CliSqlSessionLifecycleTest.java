package org.pangrova.client.cli;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.query.SqlSessionOpenRequest;
import org.pangrova.common.client.query.SqlSessionRevisionResponse;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.io.StringReader;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** CLI lifecycle over the existing Java REST client, not a running PostgreSQL Coordinator. */
class CliSqlSessionLifecycleTest {
    private static final String SESSION_PATH = "/v1/sql-sessions";
    private static final String ACTION = "--sql-session-action";
    private static final String ID = "--sql-session-id";
    private static final String KEY = "--idempotency-key";
    private static final String LIFETIME = "--sql-session-lifetime-ms";
    private static final UUID SESSION = UUID.fromString("12345678-1234-1234-1234-123456789abc");
    private static final UUID QUERY = UUID.fromString("87654321-4321-4321-4321-cba987654321");
    private static final Instant EXPIRY = Instant.parse("2026-12-01T12:00:00Z");
    private static final Map<String, String> DEFAULTS = Map.of(
            "catalog", "warehouse", "schema", "sales", "timezone", "UTC", "locale", "zh-CN");

    @Test
    void lifecycleUsesExactExistingHttpRoutesAndReceipts() throws Exception {
        var requests = new CopyOnWriteArrayList<Request>();
        var closed = new AtomicBoolean();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(SESSION_PATH, exchange -> {
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().getPath();
            byte[] bytes = exchange.getRequestBody().readAllBytes();
            requests.add(new Request(method, path, exchange.getRequestHeaders().getFirst("Idempotency-Key"),
                    exchange.getRequestHeaders().getFirst("Authorization"), bytes));
            if (method.equals("POST") && path.equals(SESSION_PATH)) {
                send(exchange, 200, revision(0, DEFAULTS));
            } else if (method.equals("GET") && path.equals(SESSION_PATH + "/" + SESSION + "/receipts/" + QUERY)) {
                send(exchange, 200, revision(1, Map.of("schema", "accepted")));
            } else if (method.equals("GET") && path.equals(SESSION_PATH + "/" + SESSION)) {
                if (closed.get()) {
                    send(exchange, 404, Map.of("error_code", "SQL_SESSION_UNAVAILABLE", "message", "Unavailable"));
                } else {
                    send(exchange, 200, revision(2, Map.of("schema", "latest")));
                }
            } else if (method.equals("DELETE") && path.equals(SESSION_PATH + "/" + SESSION)) {
                closed.set(true);
                exchange.sendResponseHeaders(204, -1);
                exchange.close();
            } else {
                send(exchange, 404, Map.of("message", "Unexpected fixture route"));
            }
        });
        server.start();
        try {
            var first = receipt(run(server, ACTION, "open", LIFETIME, "300000", KEY, "open-stable",
                    "--catalog", "warehouse", "--schema", "sales", "--timezone", "UTC", "--locale", "zh-CN"));
            assertThat(first).isEqualTo(revision(0, DEFAULTS));
            assertThat(receipt(run(server, ACTION, "open", LIFETIME, "300000", KEY, "open-stable",
                    "--catalog", "warehouse", "--schema", "sales", "--timezone", "UTC", "--locale", "zh-CN")))
                    .isEqualTo(first);
            assertThat(receipt(run(server, ACTION, "head", ID, SESSION.toString())))
                    .isEqualTo(revision(2, Map.of("schema", "latest")));
            assertThat(receipt(run(server, ACTION, "receipt", ID, SESSION.toString(), "--query-id", QUERY.toString())))
                    .isEqualTo(revision(1, Map.of("schema", "accepted")));
            var close = JsonMapperFactory.create().readTree(run(server, ACTION, "close", ID, SESSION.toString()));
            assertThat(close.path("session_id").asText()).isEqualTo(SESSION.toString());
            assertThat(close.path("closed").booleanValue()).isTrue();
            assertThat(receipt(run(server, ACTION, "receipt", ID, SESSION.toString(), "--query-id", QUERY.toString())))
                    .isEqualTo(revision(1, Map.of("schema", "accepted")));

            try (var output = new ByteArrayOutputStream();
                    var out = new PrintStream(output, false, StandardCharsets.UTF_8)) {
                assertThatThrownBy(() -> PangrovaCli.run(arguments(server, ACTION, "head", ID, SESSION.toString()),
                        reader(), out)).isInstanceOf(RuntimeException.class);
                assertThat(output.toString(StandardCharsets.UTF_8)).isEmpty();
            }
            assertThat(requests).hasSize(7).allSatisfy(request ->
                    assertThat(request.authorization()).isEqualTo("Bearer fixture-token"));
            assertThat(requests.get(0).method()).isEqualTo("POST");
            assertThat(requests.get(0).key()).isEqualTo("open-stable");
            assertThat(JsonMapperFactory.create().readValue(requests.get(0).body(), SqlSessionOpenRequest.class))
                    .isEqualTo(new SqlSessionOpenRequest(DEFAULTS, 300_000));
            assertThat(requests.get(1).key()).isEqualTo("open-stable");
            assertThat(requests.get(1).body()).isEqualTo(requests.get(0).body());
            assertThat(requests.subList(2, requests.size())).allSatisfy(request -> {
                assertThat(request.key()).isNull();
                assertThat(request.body()).isEmpty();
            });
        } finally {
            server.stop(0);
        }
    }

    @Test
    void invalidOrIncompatibleOptionsFailBeforeAnyHttpRequest() throws Exception {
        var requests = new CopyOnWriteArrayList<String>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            requests.add(exchange.getRequestURI().getPath());
            send(exchange, 500, Map.of("message", "Unexpected request"));
        });
        server.start();
        try {
            for (String[] args : new String[][] {
                    {ACTION, "unknown"}, {ACTION, "open"}, {ACTION, "open", LIFETIME, "3000"},
                    {ACTION, "open", LIFETIME, "999", KEY, "key"},
                    {ACTION, "open", LIFETIME, "86400001", KEY, "key"},
                    {ACTION, "open", LIFETIME, "1.5", KEY, "key"},
                    {ACTION, "open", LIFETIME, "1000", KEY, "bad,key"},
                    {ACTION, "open", LIFETIME, "1000", KEY, "key", "--timezone", "Not/AZone"},
                    {ACTION, "open", LIFETIME, "1000", KEY, "key", "--locale", "invalid_tag"},
                    {ACTION, "open", LIFETIME, "1000", KEY, "key", ID, SESSION.toString()},
                    {ACTION, "open", LIFETIME, "1000", KEY, "key", "--file", "query.sql"},
                    {ACTION, "head", ID, SESSION.toString(), "--catalog", "unused"},
                    {ACTION, "head", ID, SESSION.toString(), "--sql-session-revision", "0"},
                    {ACTION, "head", ID, SESSION.toString(), "--query-timeout", "1m"},
                    {ACTION, "head", ID, "1-1-1-1-1"},
                    {ACTION, "head", ID, SESSION.toString().toUpperCase(java.util.Locale.ROOT)},
                    {ACTION, "receipt", ID, SESSION.toString()},
                    {ACTION, "receipt", ID, SESSION.toString(), "--query-id", "invalid"},
                    {ACTION, "close", ID, SESSION.toString(), "--query-id", QUERY.toString()},
                    {ACTION, "close", ID, SESSION.toString(), KEY, "unused"},
                    {"--timezone", "UTC"}, {"--query-id", QUERY.toString()},
                    {LIFETIME, "1000"}
            }) {
                try (var output = new ByteArrayOutputStream();
                        var out = new PrintStream(output, false, StandardCharsets.UTF_8)) {
                    assertThatThrownBy(() -> PangrovaCli.run(arguments(server, args), reader(), out))
                            .isInstanceOf(IllegalArgumentException.class);
                    assertThat(output.toString(StandardCharsets.UTF_8)).isEmpty();
                }
            }
            assertThat(requests).isEmpty();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void closeDoesNotTreatWrongSuccessStatusAsAcknowledged() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(SESSION_PATH, exchange -> send(exchange, 200, Map.of("closed", true)));
        server.start();
        try (var output = new ByteArrayOutputStream();
                var out = new PrintStream(output, false, StandardCharsets.UTF_8)) {
            assertThatThrownBy(() -> PangrovaCli.run(arguments(server, ACTION, "close", ID, SESSION.toString()),
                    reader(), out)).isInstanceOf(RuntimeException.class);
            assertThat(output.toString(StandardCharsets.UTF_8)).isEmpty();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void failedOutputDoesNotReportSuccessfulCommandCompletion() throws Exception {
        var closed = new AtomicBoolean();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(SESSION_PATH, exchange -> {
            closed.set(true);
            exchange.sendResponseHeaders(204, -1);
            exchange.close();
        });
        server.start();
        try (var out = new PrintStream(new java.io.OutputStream() {
            @Override
            public void write(int value) throws IOException {
                throw new IOException("Fixture output is unavailable");
            }
        }, false, StandardCharsets.UTF_8)) {
            assertThatThrownBy(() -> PangrovaCli.run(arguments(server, ACTION, "close", ID, SESSION.toString()),
                    reader(), out)).isInstanceOf(java.io.UncheckedIOException.class);
            assertThat(closed).isTrue();
        } finally {
            server.stop(0);
        }
    }

    private static SqlSessionRevisionResponse revision(long revision, Map<String, String> defaults) {
        return new SqlSessionRevisionResponse(SESSION, revision, defaults, EXPIRY);
    }

    private static SqlSessionRevisionResponse receipt(String json) throws IOException {
        return JsonMapperFactory.create().readValue(json, SqlSessionRevisionResponse.class);
    }

    private static String run(HttpServer server, String... options) throws IOException {
        try (var output = new ByteArrayOutputStream();
                var out = new PrintStream(output, false, StandardCharsets.UTF_8)) {
            PangrovaCli.run(arguments(server, options), reader(), out);
            return output.toString(StandardCharsets.UTF_8);
        }
    }

    private static String[] arguments(HttpServer server, String... options) {
        var arguments = new ArrayList<>(List.of("--host", "127.0.0.1", "--port",
                Integer.toString(server.getAddress().getPort()), "--token", "fixture-token"));
        arguments.addAll(List.of(options));
        return arguments.toArray(String[]::new);
    }

    private static BufferedReader reader() {
        return new BufferedReader(new StringReader(""));
    }

    private static void send(HttpExchange exchange, int status, Object payload) throws IOException {
        byte[] body = JsonMapperFactory.create().writeValueAsBytes(payload);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, body.length);
        exchange.getResponseBody().write(body);
        exchange.close();
    }

    private record Request(String method, String path, String key, String authorization, byte[] body) {}
}

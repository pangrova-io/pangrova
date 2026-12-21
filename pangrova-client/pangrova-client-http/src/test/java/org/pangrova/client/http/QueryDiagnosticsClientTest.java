package org.pangrova.client.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.enums.ClientFailureCode;
import org.pangrova.common.client.exception.PangrovaConnectionException;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.exception.PangrovaServerException;
import org.pangrova.common.client.query.QueryHistoryStatus;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QueryDiagnosticsClientTest {
    private static final String ID = "query data 样本";
    private static final String PATH = "/v1/query/query%20data%20%E6%A0%B7%E6%9C%AC/state?history=true";
    private static final String TOKEN = "fixture-history-token";
    private static final List<String> STATES = List.of("QUEUED", "PLANNING", "SCHEDULING", "RUNNING",
            "FINISHING", "FINISHED", "FAILED", "CANCELLED");

    @TempDir
    Path directory;

    @Test
    void exactActualServerHistoricalSerializationThroughAuthenticatedTls() throws Exception {
        var received = new CopyOnWriteArrayList<Request>();
        var state = new AtomicReference<>("QUEUED");
        try (var authority = new TestTlsAuthority(directory)) {
            var identity = authority.issue("query-history-rest", "localhost", false);
            var store = directory.resolve("query-history.jks");
            TestHttpsEndpoint.writeTrustStore(store, authority.root(), "fixture-password".toCharArray());
            var server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(authority.root(), identity)));
            server.createContext("/v1/query", exchange -> {
                received.add(capture(exchange));
                sendJson(exchange, 200, QueryStatusResponse.historical(ID, state.get()));
            });
            server.start();
            try (var rest = PangrovaRestClient.builder().coordinatorHost("localhost")
                    .coordinatorPort(server.getAddress().getPort()).useTls(true).trustStorePath(store.toString())
                    .trustStorePassword("fixture-password").bearerToken(TOKEN).build()) {
                var diagnostics = rest.queryDiagnostics();
                for (String expected : STATES) {
                    state.set(expected);
                    var history = diagnostics.history(ID);
                    assertThat(history).isEqualTo(new QueryHistoryStatus(ID, expected));
                    var written = JsonMapperFactory.create().valueToTree(history);
                    var serverWritten = JsonMapperFactory.create().valueToTree(QueryStatusResponse.historical(ID, expected));
                    assertThat(written).isEqualTo(serverWritten);
                    assertThat(written.size()).isEqualTo(2);
                }
            } finally {
                server.stop(0);
            }
        }
        assertThat(received).hasSize(STATES.size()).allSatisfy(request -> {
            assertThat(request.method()).isEqualTo("GET");
            assertThat(request.path()).isEqualTo(PATH);
            assertThat(request.authorization()).isEqualTo("Bearer " + TOKEN);
            assertThat(request.routeTicket()).isNull();
            assertThat(request.bodyBytes()).isZero();
        });
    }

    @Test
    void strictTwoFieldIdentityAndStateContractRejectsInvalidDiagnostics() throws Exception {
        var reply = new AtomicReference<String>();
        var received = new AtomicInteger();
        var server = server(exchange -> {
            received.incrementAndGet();
            sendBytes(exchange, 200, reply.get().getBytes(StandardCharsets.UTF_8));
        });
        var canonical = JsonMapperFactory.writer().writeValueAsString(QueryStatusResponse.historical(ID, "FINISHED"));
        var cases = List.of("null", "[]", "{}",
                JsonMapperFactory.writer().writeValueAsString(Map.of("query_id", "unknown", "state", "FINISHED")),
                JsonMapperFactory.writer().writeValueAsString(Map.of("query_id", ID, "state", "UNKNOWN")),
                JsonMapperFactory.writer().writeValueAsString(Map.of("query_id", ID, "state", 42)),
                JsonMapperFactory.writer().writeValueAsString(Map.of("query_id", ID, "state", "FINISHED", "drained", false)),
                canonical + " {}", canonical.substring(0, canonical.length() - 1) + ",\"state\":\"FINISHED\"}");
        try (var rest = rest(server)) {
            for (String payload : cases) {
                reply.set(payload);
                assertThatThrownBy(() -> rest.queryDiagnostics().history(ID))
                        .isInstanceOf(PangrovaProtocolException.class)
                        .satisfies(error -> assertThat(((PangrovaProtocolException) error).errorCode())
                                .isEqualTo("INVALID_QUERY_DIAGNOSTICS_RESPONSE"))
                        .hasNoCause();
            }
            assertThat(received).hasValue(cases.size());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void currentObservableErrorsAreNotReplayed() throws Exception {
        var status = new AtomicInteger(404);
        var received = new AtomicInteger();
        var server = server(exchange -> {
            received.incrementAndGet();
            sendJson(exchange, status.get(), Map.of("error_code", "FIXTURE_ERROR", "message", "History unavailable"));
        });
        try (var rest = rest(server)) {
            var diagnostics = rest.queryDiagnostics();
            assertThatThrownBy(() -> diagnostics.history(ID)).isInstanceOf(PangrovaClientException.class)
                    .hasMessage("History unavailable");
            status.set(503);
            assertThatThrownBy(() -> diagnostics.history(ID)).isInstanceOf(PangrovaServerException.class)
                    .hasMessage("History unavailable");
            status.set(202);
            assertThatThrownBy(() -> diagnostics.history(ID)).isInstanceOf(PangrovaProtocolException.class);
            assertThat(received).hasValue(3);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void oversizedHistoryIsRejectedWithoutAnotherRequest() throws Exception {
        var received = new AtomicInteger();
        var server = server(exchange -> {
            received.incrementAndGet();
            try {
                sendBytes(exchange, 200, new byte[64 * 1024 + 1]);
            } catch (IOException expectedDisconnect) {
                exchange.close();
            }
        });
        try (var rest = rest(server)) {
            assertThatThrownBy(() -> rest.queryDiagnostics().history(ID))
                    .isInstanceOf(PangrovaProtocolException.class).hasMessageContaining("byte limit");
            assertThat(received).hasValue(1);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void historyDeadlineIsBoundedAndNeverReplayed() throws Exception {
        var received = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var server = server(exchange -> {
            calls.incrementAndGet();
            received.countDown();
            try {
                release.await(3, TimeUnit.SECONDS);
                sendJson(exchange, 200, QueryStatusResponse.historical(ID, "RUNNING"));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                exchange.close();
            } catch (IOException disconnected) {
                exchange.close();
            }
        });
        try (var rest = PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                .coordinatorPort(server.getAddress().getPort()).requestTimeout(Duration.ofMillis(600)).build()) {
            assertThatThrownBy(() -> rest.queryDiagnostics().history(ID))
                    .isInstanceOf(PangrovaConnectionException.class)
                    .satisfies(error -> {
                        var failure = (PangrovaConnectionException) error;
                        assertThat(failure.errorCode()).isEqualTo(ClientFailureCode.REQUEST_TIMEOUT.code());
                        assertThat(failure.failureCode()).contains(ClientFailureCode.REQUEST_TIMEOUT);
                        assertThat(failure.getMessage()).contains("Query diagnostics request");
                    });
            assertThat(received.await(1, TimeUnit.SECONDS)).isTrue();
            assertThat(calls).hasValue(1);
        } finally {
            release.countDown();
            server.stop(0);
        }
    }

    @Test
    void blankIdentityAndClosedOwnerIssueNoRequest() throws Exception {
        var received = new AtomicInteger();
        var server = server(exchange -> {
            received.incrementAndGet();
            sendJson(exchange, 200, QueryStatusResponse.historical(ID, "RUNNING"));
        });
        try {
            var rest = rest(server);
            var diagnostics = rest.queryDiagnostics();
            try {
                assertThatThrownBy(() -> diagnostics.history(null)).isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> diagnostics.history(" ")).isInstanceOf(IllegalArgumentException.class);
            } finally {
                rest.close();
            }
            assertThatThrownBy(() -> diagnostics.history(ID)).isInstanceOf(IllegalStateException.class);
            assertThat(received).hasValue(0);
        } finally {
            server.stop(0);
        }
    }

    private static HttpServer server(com.sun.net.httpserver.HttpHandler handler) throws IOException {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/query", handler);
        server.start();
        return server;
    }

    private static PangrovaRestClient rest(HttpServer server) {
        return PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                .coordinatorPort(server.getAddress().getPort()).requestTimeout(Duration.ofSeconds(5)).build();
    }

    private static Request capture(HttpExchange exchange) throws IOException {
        return new Request(exchange.getRequestMethod(), exchange.getRequestURI().toASCIIString(),
                exchange.getRequestHeaders().getFirst("Authorization"),
                exchange.getRequestHeaders().getFirst(QueryOwnerEndpoint.ROUTE_HEADER),
                exchange.getRequestBody().readAllBytes().length);
    }

    private static void sendJson(HttpExchange exchange, int status, Object payload) throws IOException {
        sendBytes(exchange, status, JsonMapperFactory.writer().writeValueAsBytes(payload));
    }

    private static void sendBytes(HttpExchange exchange, int status, byte[] payload) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, payload.length);
        try (exchange) {
            exchange.getResponseBody().write(payload);
        }
    }

    private record Request(String method, String path, String authorization, String routeTicket, int bodyBytes) {}
}

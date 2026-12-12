package org.pangrova.client.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Pins the wire contract between {@code GET /v1/lineage/*} and the durable lineage responses. */
class LineageClientTest {
    private static final String QUERY_ID = "query 样本";
    private static final String TOKEN = "fixture-lineage-token";

    @Test
    void exactQueryLineageUsesTheEncodedIdentifierAndKeepsEveryColumn() throws Exception {
        var received = new ArrayList<Request>();
        var server = server(exchange -> {
            received.add(capture(exchange));
            sendJson(exchange, 200, fact());
        });
        try (var rest = rest(server)) {
            var lineage = rest.lineage().findByQueryId(QUERY_ID);
            assertThat(lineage.get("queryId").asText()).isEqualTo(QUERY_ID);
            assertThat(lineage.get("phase").asText()).isEqualTo("COMPLETE");
            assertThat(lineage.get("timestampMs").asLong()).isEqualTo(1_700_000_000_000L);
            assertThat(lineage.get("sql").asText()).isEqualTo("SELECT id FROM src");
            assertThat(lineage.path("inputs").get(0).get("name").asText()).isEqualTo("src");
            assertThat(lineage.path("inputs").get(0).path("columns").get(0).get("derivation").asText())
                    .isEqualTo("DIRECT");
            assertThat(lineage.path("outputs").get(0).path("columns").get(0).get("name").asText()).isEqualTo("id");
        } finally {
            server.stop(0);
        }
        assertThat(received).containsExactly(new Request("GET",
                "/v1/lineage/query?query_id=query%20%E6%A0%B7%E6%9C%AC", "Bearer " + TOKEN));
    }

    @Test
    void datasetLookupsClampTheLimitAndKeepTheListEnvelope() throws Exception {
        var received = new ArrayList<Request>();
        var server = server(exchange -> {
            received.add(capture(exchange));
            sendJson(exchange, 200, Map.of("results", List.of(fact())));
        });
        try (var rest = rest(server)) {
            var lineage = rest.lineage();
            assertThat(lineage.findBySourceDataset("src", 0).path("results")).hasSize(1);
            assertThat(lineage.findByTargetDataset("src", 500).path("results")).hasSize(1);
        } finally {
            server.stop(0);
        }
        assertThat(received).containsExactly(
                new Request("GET", "/v1/lineage/source?dataset=src&limit=1", "Bearer " + TOKEN),
                new Request("GET", "/v1/lineage/target?dataset=src&limit=500", "Bearer " + TOKEN));
    }

    @Test
    void deniedAndAbsentLineageSurfaceTheCoordinatorDiagnostic() throws Exception {
        var status = new AtomicReference<>(403);
        var reply = new AtomicReference<Map<String, Object>>(Map.of());
        var server = server(exchange -> sendJson(exchange, status.get(), reply.get()));
        try (var rest = rest(server)) {
            var lineage = rest.lineage();
            reply.set(error(PangrovaErrorCode.REST_ACCESS_DENIED.name(),
                    "Lineage requires an active tenant-bound identity"));
            assertThatThrownBy(() -> lineage.findByQueryId(QUERY_ID))
                    .isInstanceOf(PangrovaClientException.class)
                    .hasMessage("Lineage requires an active tenant-bound identity");

            status.set(404);
            reply.set(error(PangrovaErrorCode.REST_NOT_FOUND.name(),
                    "No lineage found for query " + QUERY_ID));
            assertThatThrownBy(() -> lineage.findBySourceDataset("src", 20))
                    .isInstanceOf(PangrovaClientException.class)
                    .satisfies(error -> assertThat(((PangrovaClientException) error).errorCode())
                            .isEqualTo(PangrovaErrorCode.REST_NOT_FOUND.name()))
                    .hasMessage("No lineage found for query " + QUERY_ID);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void nonContractBodiesAreRejectedWithoutReplay() throws Exception {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var body = new AtomicReference<>("{\"queryId\":\"other\"} {}");
        var server = server(exchange -> {
            calls.incrementAndGet();
            sendBytes(exchange, 200, body.get().getBytes(StandardCharsets.UTF_8));
        });
        try (var rest = rest(server)) {
            assertThatThrownBy(() -> rest.lineage().findByQueryId(QUERY_ID))
                    .isInstanceOf(PangrovaProtocolException.class).hasNoCause();
            body.set("{\"queryId\":\"other\"");
            assertThatThrownBy(() -> rest.lineage().findByQueryId(QUERY_ID))
                    .isInstanceOf(PangrovaProtocolException.class).hasNoCause();
            assertThat(calls).hasValue(2);
        } finally {
            server.stop(0);
        }
    }

    private static Map<String, Object> error(String code, String message) {
        return Map.of("error_code", code, "error_type", "USER_ERROR", "message", message);
    }

    private static Map<String, Object> fact() {
        return Map.of("queryId", QUERY_ID, "phase", "COMPLETE", "timestampMs", 1_700_000_000_000L,
                "sql", "SELECT id FROM src",
                "inputs", List.of(Map.of("namespace", "pangrova", "name", "src",
                        "columns", List.of(Map.of("name", "id", "derivation", "DIRECT")))),
                "outputs", List.of(Map.of("namespace", "pangrova", "name", "dst",
                        "columns", List.of(Map.of("name", "id", "derivation", "DIRECT")))));
    }

    private static HttpServer server(com.sun.net.httpserver.HttpHandler handler) throws IOException {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/lineage", handler);
        server.start();
        return server;
    }

    private static PangrovaRestClient rest(HttpServer server) {
        return PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                .coordinatorPort(server.getAddress().getPort()).bearerToken(TOKEN)
                .requestTimeout(java.time.Duration.ofSeconds(5)).build();
    }

    private static Request capture(HttpExchange exchange) throws IOException {
        return new Request(exchange.getRequestMethod(), exchange.getRequestURI().toASCIIString(),
                exchange.getRequestHeaders().getFirst("Authorization"));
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

    private record Request(String method, String path, String authorization) {}
}

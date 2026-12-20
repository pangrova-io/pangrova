package org.pangrova.client.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.client.http.enums.QueryProfileSource;
import org.pangrova.common.client.error.ErrorDetail;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.enums.ClientFailureCode;
import org.pangrova.common.client.exception.PangrovaConnectionException;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.exception.PangrovaServerException;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QueryProfileClientTest {
    private static final String ID = "query profile 样本";
    private static final String PATH = "/v1/query/profile/query%20profile%20%E6%A0%B7%E6%9C%AC/json";
    private static final String SVG_PATH = PATH.substring(0, PATH.length() - "/json".length());
    private static final byte[] SVG_BODY = "<svg xmlns=\"http://www.w3.org/2000/svg\"><title>Scan 样本</title></svg>"
            .getBytes(StandardCharsets.UTF_8);
    private static final long LARGE = 9_007_199_254_740_993L;
    private static final String TOKEN = "fixture-profile-token";

    @TempDir
    Path directory;

    @Test
    void explicitCurrentAndHistoricalProfilesUseSameTlsOwnerAndRetainCompleteMetrics() throws Exception {
        var received = new CopyOnWriteArrayList<Request>();
        var payload = profile();
        var svgAccept = new AtomicReference<String>();
        try (var authority = new TestTlsAuthority(directory)) {
            var identity = authority.issue("query-profile-rest", "localhost", false);
            var store = directory.resolve("query-profile.jks");
            TestHttpsEndpoint.writeTrustStore(store, authority.root(), "fixture-password".toCharArray());
            var server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(authority.root(), identity)));
            server.createContext("/v1/query", exchange -> {
                received.add(capture(exchange));
                if (SVG_PATH.equals(exchange.getRequestURI().toASCIIString())) {
                    svgAccept.set(exchange.getRequestHeaders().getFirst("Accept"));
                    sendBytes(exchange, 200, "Image/SVG+XML; charset=utf-8", SVG_BODY);
                } else {
                    sendJson(exchange, 200, payload);
                }
            });
            server.start();
            try (var rest = PangrovaRestClient.builder().coordinatorHost("localhost")
                    .coordinatorPort(server.getAddress().getPort()).useTls(true).trustStorePath(store.toString())
                    .trustStorePassword("fixture-password").bearerToken(TOKEN).build()) {
                var diagnostics = rest.queryDiagnostics();
                for (var source : QueryProfileSource.values()) {
                    var observed = diagnostics.profile(ID, source);
                    assertThat(observed.queryId()).isEqualTo(ID);
                    assertThat(observed.source()).isEqualTo(source);
                    assertThat(observed.success()).isTrue();
                    assertThat(observed.telemetryAvailable()).isTrue();
                    assertThat(observed.totals().wallTimeMs()).isEqualTo(LARGE);
                    assertThat(observed.totals().nativeCpuTimeMs()).isEqualTo(Long.MAX_VALUE);
                    assertThat(observed.totals().nativeSpilledBytes()).isEqualTo(LARGE);
                    assertThat(observed.totals().outputRows()).isEqualTo(20L);
                    assertThat(observed.taskAttempts()).hasSize(1);
                    assertThat(observed.taskAttempts().get(0)).containsEntry("planEpoch", LARGE);
                    assertThat(observed.document().get("attempts")).isSameAs(observed.taskAttempts());
                    assertThat(JsonMapperFactory.writer().writeValueAsString(observed.document()))
                            .isEqualTo(JsonMapperFactory.writer().writeValueAsString(payload));
                    assertThat(observed.toString()).doesNotContain("SELECT", TOKEN);
                    assertThatThrownBy(observed.document()::clear).isInstanceOf(UnsupportedOperationException.class);
                    assertThatThrownBy(observed.taskAttempts()::clear).isInstanceOf(UnsupportedOperationException.class);
                    var attempt = observed.taskAttempts().get(0);
                    assertThatThrownBy(attempt::clear).isInstanceOf(UnsupportedOperationException.class);
                    var reads = (Map<?, ?>) attempt.get("nativeObjectReads");
                    assertThat(reads.get("parquetRangeHitBytes")).isEqualTo(LARGE);
                    var operators = (List<?>) attempt.get("operators");
                    var udf = (List<?>) ((Map<?, ?>) operators.get(0)).get("jvmFunctions");
                    assertThat(((Map<?, ?>) udf.get(0)).get("transportNanos")).isEqualTo(LARGE);
                    assertThatThrownBy(operators::clear).isInstanceOf(UnsupportedOperationException.class);
                    assertThatThrownBy(((Map<?, ?>) operators.get(0))::clear)
                            .isInstanceOf(UnsupportedOperationException.class);
                }
                assertThat(diagnostics.flameGraph(ID)).containsExactly(SVG_BODY);
            } finally {
                server.stop(0);
            }
        }
        assertThat(svgAccept).hasValue("image/svg+xml");
        assertThat(received).containsExactly(
                new Request("GET", PATH, "Bearer " + TOKEN, null, 0),
                new Request("GET", PATH + "?history=true", "Bearer " + TOKEN, null, 0),
                new Request("GET", SVG_PATH, "Bearer " + TOKEN, null, 0));
    }

    @Test
    void absentTelemetryAndNullableAuditDataRemainAbsent() throws Exception {
        var payload = profile();
        payload.put("sql", null);
        payload.put("attempts", List.of());
        payload.put("executionGraph", null);
        payload.put("telemetryAvailable", false);
        payload.put("success", false);
        var unmeasured = new LinkedHashMap<String, Object>();
        unmeasured.put("wallTimeMs", 1001L);
        unmeasured.put("nativeCpuTimeMs", null);
        unmeasured.put("nativeSpilledBytes", null);
        unmeasured.put("outputRows", null);
        payload.put("totals", unmeasured);
        var server = server(exchange -> sendJson(exchange, 200, payload));
        try (var rest = rest(server)) {
            var observed = rest.queryDiagnostics().profile(ID, QueryProfileSource.DURABLE_HISTORY);
            assertThat(observed.telemetryAvailable()).isFalse();
            assertThat(observed.success()).isFalse();
            assertThat(observed.taskAttempts()).isEmpty();
            assertThat(observed.document()).containsEntry("executionGraph", null).containsEntry("sql", null);
            assertThat(observed.totals().wallTimeMs()).isEqualTo(1001L);
            assertThat(observed.totals().nativeCpuTimeMs()).isNull();
            assertThat(observed.totals().nativeSpilledBytes()).isNull();
            assertThat(observed.totals().outputRows()).isNull();
            assertThat(observed.document().get("totals")).isEqualTo(unmeasured);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void malformedOrInconsistentProfilesAreNotAcceptedOrReplayed() throws Exception {
        var reply = new AtomicReference<String>();
        var calls = new AtomicInteger();
        var server = server(exchange -> {
            calls.incrementAndGet();
            sendBytes(exchange, 200, reply.get().getBytes(StandardCharsets.UTF_8));
        });
        var cases = List.<Consumer<Map<String, Object>>>of(
                value -> value.put("queryId", "another-query"),
                value -> value.put("success", "true"),
                value -> value.put("telemetryAvailable", false),
                value -> value.put("attempts", List.of(42)),
                value -> value.remove("executionGraph"),
                value -> value.put("totals", Map.of("wallTimeMs", 1, "nativeCpuTimeMs", 1.5,
                        "nativeSpilledBytes", 1, "outputRows", 1)),
                value -> value.remove("totals"),
                value -> value.put("attempts", List.of(Map.of("counter", BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE)))),
                value -> value.put("sql", List.of("not text")));
        var malformed = new ArrayList<String>();
        for (var change : cases) {
            var payload = profile();
            change.accept(payload);
            malformed.add(JsonMapperFactory.writer().writeValueAsString(payload));
        }
        var json = JsonMapperFactory.writer().writeValueAsString(profile());
        malformed.add(json + " {}");
        malformed.add(json.substring(0, json.length() - 1) + ",\"success\":true}");
        malformed.add("{\"queryId\":\"fixture\",\"executionGraph\":" + "[".repeat(65) + "0" + "]".repeat(65) + "}");
        try (var rest = rest(server)) {
            for (String value : malformed) {
                reply.set(value);
                assertThatThrownBy(() -> rest.queryDiagnostics().profile(ID, QueryProfileSource.CURRENT_COORDINATOR))
                        .isInstanceOf(PangrovaProtocolException.class)
                        .satisfies(error -> assertThat(((PangrovaProtocolException) error).errorCode())
                                .isEqualTo("INVALID_QUERY_DIAGNOSTICS_RESPONSE"))
                        .hasNoCause();
            }
            assertThat(calls).hasValue(malformed.size());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void remoteMissingAndUnavailableProfilesDoNotRetryOrOpenResult() throws Exception {
        var calls = new AtomicInteger();
        var status = new AtomicInteger(404);
        var server = server(exchange -> {
            calls.incrementAndGet();
            sendJson(exchange, status.get(), Map.of("error_code", "FIXTURE_ERROR", "message", "Profile unavailable"));
        });
        try (var rest = rest(server)) {
            var diagnostics = rest.queryDiagnostics();
            assertThatThrownBy(() -> diagnostics.profile(ID, QueryProfileSource.CURRENT_COORDINATOR))
                    .isInstanceOf(PangrovaClientException.class).hasMessage("Profile unavailable");
            status.set(503);
            assertThatThrownBy(() -> diagnostics.profile(ID, QueryProfileSource.DURABLE_HISTORY))
                    .isInstanceOf(PangrovaServerException.class).hasMessage("Profile unavailable");
            assertThat(calls).hasValue(2);
            rest.close();
            assertThatThrownBy(() -> diagnostics.profile(ID, QueryProfileSource.DURABLE_HISTORY))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(calls).hasValue(2);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void flameGraphRespectsActualStatusAndRepresentationWithoutReplay() throws Exception {
        var calls = new AtomicInteger();
        var status = new AtomicInteger(404);
        var contentType = new AtomicReference<>("application/json");
        var body = new AtomicReference<>(JsonMapperFactory.writer().writeValueAsBytes(
                new ErrorDetail("REST_NOT_FOUND", "REST_NOT_FOUND", "Profile unavailable")));
        var endpoint = server(exchange -> {
            calls.incrementAndGet();
            sendBytes(exchange, status.get(), contentType.get(), body.get());
        });
        try (var rest = rest(endpoint)) {
            var diagnostics = rest.queryDiagnostics();
            assertThatThrownBy(() -> diagnostics.flameGraph(ID))
                    .isInstanceOf(PangrovaClientException.class).hasMessage("Profile unavailable");
            status.set(501);
            body.set(JsonMapperFactory.writer().writeValueAsBytes(
                    new ErrorDetail("UNSUPPORTED_CAPABILITY", "UNSUPPORTED_CAPABILITY", "Profiler unavailable")));
            assertThatThrownBy(() -> diagnostics.flameGraph(ID))
                    .isInstanceOf(PangrovaServerException.class).hasMessage("Profiler unavailable");
            status.set(200);
            body.set(SVG_BODY);
            assertThatThrownBy(() -> diagnostics.flameGraph(ID))
                    .isInstanceOf(PangrovaProtocolException.class).hasNoCause();
            contentType.set("image/svg+xml");
            body.set(new byte[0]);
            assertThatThrownBy(() -> diagnostics.flameGraph(ID))
                    .isInstanceOf(PangrovaProtocolException.class).hasNoCause();
            status.set(202);
            body.set(SVG_BODY);
            assertThatThrownBy(() -> diagnostics.flameGraph(ID))
                    .isInstanceOf(PangrovaProtocolException.class).hasNoCause();
            status.set(200);
            assertThat(diagnostics.flameGraph(ID)).containsExactly(SVG_BODY);
            assertThat(calls).hasValue(6);
        } finally {
            endpoint.stop(0);
        }
    }

    @Test
    void oversizedAndDelayedProfilesRemainBounded() throws Exception {
        var calls = new AtomicInteger();
        var oversized = server(exchange -> {
            calls.incrementAndGet();
            long length = 16L * 1024 * 1024 + 1;
            exchange.sendResponseHeaders(200, length);
            byte[] chunk = new byte[8192];
            try (exchange) {
                var output = exchange.getResponseBody();
                while (length > 0) {
                    int count = (int) Math.min(chunk.length, length);
                    output.write(chunk, 0, count);
                    length -= count;
                }
            } catch (IOException disconnected) {
                exchange.close();
            }
        });
        try (var rest = rest(oversized)) {
            assertThatThrownBy(() -> rest.queryDiagnostics().profile(ID, QueryProfileSource.DURABLE_HISTORY))
                    .isInstanceOf(PangrovaProtocolException.class).hasMessageContaining("byte limit");
            assertThatThrownBy(() -> rest.queryDiagnostics().flameGraph(ID))
                    .isInstanceOf(PangrovaProtocolException.class).hasMessageContaining("byte limit");
        } finally {
            oversized.stop(0);
        }
        var latch = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var delayed = server(exchange -> {
            calls.incrementAndGet();
            latch.countDown();
            try {
                release.await(3, TimeUnit.SECONDS);
                sendJson(exchange, 200, profile());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                exchange.close();
            } catch (IOException disconnected) {
                exchange.close();
            }
        });
        try (var rest = PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                .coordinatorPort(delayed.getAddress().getPort()).requestTimeout(Duration.ofMillis(600)).build()) {
            assertThatThrownBy(() -> rest.queryDiagnostics().profile(ID, QueryProfileSource.CURRENT_COORDINATOR))
                    .isInstanceOf(PangrovaConnectionException.class)
                    .satisfies(error -> {
                        var failure = (PangrovaConnectionException) error;
                        assertThat(failure.errorCode()).isEqualTo(ClientFailureCode.REQUEST_TIMEOUT.code());
                        assertThat(failure.failureCode()).contains(ClientFailureCode.REQUEST_TIMEOUT);
                        assertThat(failure.getMessage()).contains("Query diagnostics request");
                    });
            assertThat(latch.await(1, TimeUnit.SECONDS)).isTrue();
            assertThat(calls).hasValue(3);
        } finally {
            release.countDown();
            delayed.stop(0);
        }
    }

    private static Map<String, Object> profile() {
        var payload = new LinkedHashMap<String, Object>();
        payload.put("queryId", ID);
        payload.put("sql", "SELECT id FROM fixture");
        payload.put("success", true);
        payload.put("attempts", List.of(attempt()));
        payload.put("totals", Map.of("wallTimeMs", LARGE, "nativeCpuTimeMs", Long.MAX_VALUE,
                "nativeSpilledBytes", LARGE, "outputRows", 20));
        payload.put("telemetryAvailable", true);
        payload.put("executionGraph", Map.of("stages", List.of(Map.of("stageId", 1, "taskType", "SCAN",
                "plannedParallelism", 1)), "exchanges", List.of(), "transitions", List.of(), "selectedAttempts", List.of(),
                "downstreamPreparations", List.of(), "stageDispatchWork", List.of(), "runtimeFilterWaits", List.of()));
        return payload;
    }

    private static Map<String, Object> attempt() {
        var result = new LinkedHashMap<String, Object>();
        result.put("stageId", 1);
        result.put("partitionId", 0);
        result.put("planEpoch", LARGE);
        result.put("attemptId", 2);
        result.put("taskId", "task-2");
        result.put("workerId", "worker-1");
        result.put("reportState", "FINISHED");
        result.put("reportSequence", LARGE);
        result.put("elapsedTimeMs", 1001);
        result.put("cpuTimeMs", 100);
        result.put("backpressureWaitMs", 0);
        result.put("operators", List.of(Map.ofEntries(Map.entry("operatorType", "Scan"), Map.entry("planNodeId", "n1"),
                Map.entry("inputRows", LARGE), Map.entry("outputRows", 20), Map.entry("inputBytes", 80),
                Map.entry("outputBytes", 40), Map.entry("cpuNanos", 400), Map.entry("wallNanos", 800),
                Map.entry("peakMemoryBytes", 1024), Map.entry("spillBytes", 0), Map.entry("blockedNanos", 0),
                Map.entry("waitForProducerNanos", 0), Map.entry("waitForConsumerNanos", 0),
                Map.entry("waitForSplitNanos", 0), Map.entry("waitForConnectorNanos", 0),
                Map.entry("jvmFunctions", List.of(Map.of("kind", "GOVERNED", "batches", 1,
                        "rows", 7, "transportNanos", LARGE))))));
        result.put("nativeObjectReads", Map.of("requestedBytes", LARGE, "returnedBytes", LARGE, "payloadCalls", 1,
                "metadataCalls", 2, "failedCalls", 0, "s3SdkAttempts", 3, "s3SdkRetries", 0,
                "s3ResponseBodyBytes", LARGE, "parquetRangeHitBytes", LARGE, "parquetRangeFillBytes", 4096));
        var delivery = new LinkedHashMap<String, Object>();
        delivery.put("payloadBatches", 0);
        delivery.put("firstPayloadNanos", null);
        delivery.put("producerEofNanos", 123L);
        delivery.put("transportCompleteNanos", 456L);
        result.put("nativeResultDelivery", delivery);
        return result;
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
        sendBytes(exchange, status, "application/json", payload);
    }

    private static void sendBytes(HttpExchange exchange, int status, String contentType, byte[] payload)
            throws IOException {
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.sendResponseHeaders(status, payload.length);
        try (exchange) {
            exchange.getResponseBody().write(payload);
        }
    }

    private record Request(String method, String path, String authorization, String routeTicket, int bodyBytes) {}
}

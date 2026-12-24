package org.pangrova.client.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.exception.PangrovaConnectionException;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.stage.StageImportRequest;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.common.enums.StageImportState;

class StageImportClientTest {
    private static final String PATH = "/v1/stage-imports";
    private static final UUID IMPORT = UUID.randomUUID();
    private static final UUID STAGE = UUID.randomUUID();
    private static final UUID TABLE = UUID.randomUUID();
    private static final String MANIFEST = "a".repeat(64);

    @Test
    void exactLogicalIntentStatusCancelAndTerminalWaitUseOneRestOwner() throws Exception {
        var requests = new CopyOnWriteArrayList<Request>();
        var observations = new AtomicInteger();
        var server = server(exchange -> {
            requests.add(capture(exchange));
            String method = exchange.getRequestMethod();
            if (method.equals("POST")) {
                send(exchange, 202, wire(IMPORT, "DISCOVERING", 2, 0, null, null));
            } else if (method.equals("DELETE")) {
                send(exchange, 202, wire(IMPORT, "CANCEL_REQUESTED", 2, 1, null, null));
            } else {
                String state = switch (observations.getAndIncrement()) {
                    case 0 -> "PREPARING";
                    case 1 -> "CANCEL_REQUESTED";
                    default -> "ABORTED";
                };
                send(exchange, 200, wire(IMPORT, state, 2, 1, null, null));
            }
        });
        try (var client = client(server, Duration.ofSeconds(4))) {
            var stage = client.stageImports();
            var mutable = new ArrayList<>(List.of("media/photo.jpg", "文档/report.txt"));
            var request = new StageImportRequest(IMPORT, STAGE, TABLE, StageSourceSelection.discoverCurrent(mutable));
            mutable.clear();
            assertThatThrownBy(() -> request.selection().sources().clear())
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThat(stage.submitImport(request).state()).isEqualTo(StageImportState.DISCOVERING);
            assertThat(stage.status(IMPORT).state()).isEqualTo(StageImportState.PREPARING);
            var cancel = stage.cancel(IMPORT);
            assertThat(cancel.state()).isEqualTo(StageImportState.CANCEL_REQUESTED);
            assertThat(cancel.terminal()).isFalse();
            var terminal = stage.await(IMPORT, Duration.ofSeconds(3));
            assertThat(terminal.state()).isEqualTo(StageImportState.ABORTED);
            assertThat(terminal.terminal()).isTrue();
            assertThat(requests).hasSize(5);
            assertThat(requests.get(0).method()).isEqualTo("POST");
            assertThat(requests.get(0).path()).isEqualTo(PATH);
            assertThat(requests.get(0).body()).isNotEmpty();
            var body = JsonMapperFactory.create().readTree(requests.get(0).body());
            assertThat(body.size()).isEqualTo(4);
            assertThat(body.path("importId").asText()).isEqualTo(IMPORT.toString());
            assertThat(body.path("stageId").asText()).isEqualTo(STAGE.toString());
            assertThat(body.path("destinationTableId").asText()).isEqualTo(TABLE.toString());
            assertThat(JsonMapperFactory.create().readValue(requests.get(0).body(), StageImportRequest.class))
                    .isEqualTo(request);
            assertThat(requests.subList(1, requests.size())).allSatisfy(received -> {
                assertThat(received.path()).isEqualTo(PATH + "/" + IMPORT);
                assertThat(received.body()).isEmpty();
            });
            assertThat(requests.stream().map(Request::method).toList())
                    .containsExactly("POST", "GET", "DELETE", "GET", "GET");
            assertThat(requests).allSatisfy(received -> {
                assertThat(received.authorization()).isEqualTo("Bearer stage-fixture");
                assertThat(received.idempotencyKey()).isNull();
            });
            client.close();
            assertThatThrownBy(() -> stage.status(IMPORT)).isInstanceOf(RuntimeException.class);
            assertThat(requests).hasSize(5);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void lostSubmitResponseCanOnlyRecoverMatchingOriginalRequestByGet() throws Exception {
        var request = new StageImportRequest(IMPORT, STAGE, TABLE,
                StageSourceSelection.expectedExact(List.of(new StageSourceSelection.Source("a.jpg", "v7", 9L))));
        var calls = new CopyOnWriteArrayList<String>();
        var receivedIntent = new java.util.concurrent.atomic.AtomicReference<StageImportRequest>();
        var replyDigest = new java.util.concurrent.atomic.AtomicReference<>(request.requestSha256());
        var server = server(exchange -> {
            var received = capture(exchange);
            calls.add(received.method());
            if ("POST".equals(received.method())) {
                receivedIntent.set(JsonMapperFactory.create().readValue(received.body(), StageImportRequest.class));
                exchange.close(); // Actual lost transport acknowledgement.
                return;
            }
            var response = wire(IMPORT, "DISCOVERING", 1, 0, null, null);
            response.put("requestSha256", replyDigest.get());
            send(exchange, 200, response);
        });
        try (var client = client(server, Duration.ofSeconds(2))) {
            var stage = client.stageImports();
            assertThatThrownBy(() -> stage.submitImport(request)).isInstanceOf(PangrovaConnectionException.class);
            assertThat(receivedIntent.get()).isEqualTo(request);
            assertThat(stage.statusFor(request).requestSha256()).isEqualTo(request.requestSha256());
            replyDigest.set("b".repeat(64));
            assertThatThrownBy(() -> stage.statusFor(request)).isInstanceOf(PangrovaProtocolException.class);
            replyDigest.set(null);
            assertThatThrownBy(() -> stage.statusFor(request)).isInstanceOf(PangrovaProtocolException.class);
            assertThat(stage.status(IMPORT).requestSha256()).isNull();
            assertThat(calls).containsExactly("POST", "GET", "GET", "GET", "GET");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void exactSelectionSendsOneCanonicalIntentWithoutFallback() throws Exception {
        var requests = new CopyOnWriteArrayList<Request>();
        var server = server(exchange -> {
            requests.add(capture(exchange));
            send(exchange, 202, wire(IMPORT, "DISCOVERING", 2, 0, null, null));
        });
        try (var client = client(server, Duration.ofSeconds(2))) {
            var selection = StageSourceSelection.expectedExact(List.of(
                    new StageSourceSelection.Source("z.pdf", "opaque-version-z", 99L),
                    new StageSourceSelection.Source("a.jpg", "opaque-version-a", 0L)));
            var request = new StageImportRequest(IMPORT, STAGE, TABLE, selection);
            assertThat(client.stageImports().submitImport(request).requestedSources()).isEqualTo(2);
            assertThat(requests).hasSize(1);
            var captured = requests.get(0);
            assertThat(captured.method()).isEqualTo("POST");
            assertThat(captured.path()).isEqualTo(PATH);
            var json = JsonMapperFactory.create();
            var body = json.readTree(captured.body());
            assertThat(body.has("paths")).isFalse();
            assertThat(body.has("expectedSources")).isFalse();
            assertThat(body.path("selection").path("mode").textValue()).isEqualTo("EXPECTED_EXACT");
            assertThat(body.path("selection").path("sources").get(0).path("relativePath").textValue())
                    .isEqualTo("a.jpg");
            assertThat(body.path("selection").path("sources").get(0).path("immutableVersionId").textValue())
                    .isEqualTo("opaque-version-a");
            assertThat(body.path("selection").path("sources").get(0).path("sizeBytes").longValue()).isZero();
            assertThat(json.readValue(captured.body(), StageImportRequest.class)).isEqualTo(request);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void invalidLocalIntentAndTimeoutNeverSendRequests() throws Exception {
        var requests = new AtomicInteger();
        var server = server(exchange -> {
            requests.incrementAndGet();
            send(exchange, 500, Map.of("message", "Unexpected request"));
        });
        try (var client = client(server, Duration.ofSeconds(2))) {
            var stage = client.stageImports();
            assertThatThrownBy(() -> StageSourceSelection.discoverCurrent(List.of()))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> StageSourceSelection.discoverCurrent(List.of("a.txt", "a.txt")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> StageSourceSelection.discoverCurrent(
                    java.util.stream.IntStream.rangeClosed(0, StageSourceSelection.MAX_SOURCES)
                            .mapToObj(value -> "source-" + value).toList()))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> StageSourceSelection.discoverCurrent(List.of("")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> stage.status(null)).isInstanceOf(RuntimeException.class);
            assertThatThrownBy(() -> stage.await(IMPORT, Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
            assertThat(requests).hasValue(0);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void malformedOrMismatchedReceiptsAreNotAccepted() throws Exception {
        List<Map<String, Object>> invalid = new ArrayList<>();
        invalid.add(wire(UUID.randomUUID(), "DISCOVERING", 2, 0, null, null));
        invalid.add(wire(IMPORT, "UNKNOWN", 2, 0, null, null));
        invalid.add(wire(IMPORT, "PUBLISHED", 2, 1, MANIFEST, null));
        invalid.add(wire(IMPORT, "PUBLISHED", 2, 2, null, null));
        invalid.add(wire(IMPORT, "PREPARING", 2, 1, "bad-digest", null));
        invalid.add(wire(IMPORT, "FAILED", 2, 1, null, null));
        invalid.add(wire(IMPORT, "WRITING", 2, 1, null, "UNEXPECTED"));
        for (Object wrong : List.of("2", 2.5, true, -1, (long) Integer.MAX_VALUE + 1)) {
            var fields = wire(IMPORT, "DISCOVERING", 2, 0, null, null);
            fields.put("requestedSources", wrong);
            invalid.add(fields);
        }
        var responses = new java.util.concurrent.ConcurrentLinkedQueue<>(invalid);
        var server = server(exchange -> send(exchange, 200, responses.remove()));
        try (var client = client(server, Duration.ofSeconds(2))) {
            for (int i = 0; i < invalid.size(); i++) {
                assertThatThrownBy(() -> client.stageImports().status(IMPORT))
                        .isInstanceOf(PangrovaProtocolException.class);
            }
            assertThat(responses).isEmpty();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void exactHttpStatusAndRequestedSourceCountAreRequired() throws Exception {
        var calls = new AtomicInteger();
        var server = server(exchange -> {
            int call = calls.getAndIncrement();
            if (call == 0) {
                send(exchange, 200, wire(IMPORT, "DISCOVERING", 2, 0, null, null));
            } else if (call == 1) {
                send(exchange, 202, wire(IMPORT, "DISCOVERING", 1, 0, null, null));
            } else if (call == 2) {
                send(exchange, 200, wire(IMPORT, "CANCEL_REQUESTED", 2, 0, null, null));
            } else {
                send(exchange, 202, wire(IMPORT, "PUBLISHED", 2, 2, MANIFEST, null));
            }
        });
        try (var client = client(server, Duration.ofSeconds(2))) {
            var stage = client.stageImports();
            var request = new StageImportRequest(IMPORT, STAGE, TABLE,
                    StageSourceSelection.discoverCurrent(List.of("a.txt", "b.txt")));
            assertThatThrownBy(() -> stage.submitImport(request)).isInstanceOf(PangrovaProtocolException.class);
            assertThatThrownBy(() -> stage.submitImport(request)).isInstanceOf(PangrovaProtocolException.class);
            assertThatThrownBy(() -> stage.cancel(IMPORT)).isInstanceOf(PangrovaProtocolException.class);
            var published = stage.submitImport(request);
            assertThat(published.terminal()).isTrue();
            assertThat(published.manifestSha256()).isEqualTo(MANIFEST);
            assertThat(calls).hasValue(4);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void mutationHttpFailureIsOneShotEvenWithDefaultRetryPolicy() throws Exception {
        var calls = new CopyOnWriteArrayList<String>();
        var server = server(exchange -> {
            calls.add(exchange.getRequestMethod());
            send(exchange, 503, Map.of("error_code", "SERVICE_UNAVAILABLE", "message", "Fixture unavailable"));
        });
        try (var client = client(server, Duration.ofSeconds(2))) {
            var stage = client.stageImports();
            assertThatThrownBy(() -> stage.submitImport(new StageImportRequest(
                    IMPORT, STAGE, TABLE, StageSourceSelection.discoverCurrent(List.of("a.txt")))))
                    .isInstanceOf(PangrovaClientException.class);
            assertThatThrownBy(() -> stage.cancel(IMPORT)).isInstanceOf(PangrovaClientException.class);
            assertThatThrownBy(() -> stage.retireDisplaced(IMPORT, MANIFEST, "b".repeat(64)))
                    .isInstanceOf(PangrovaClientException.class);
            assertThat(calls).containsExactly("POST", "DELETE", "POST");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void displacedRetirementRequiresTheOriginalLogicalIdentityAndAbsenceObservation() throws Exception {
        String source = "b".repeat(64);
        var requests = new CopyOnWriteArrayList<Request>();
        var server = server(exchange -> {
            requests.add(capture(exchange));
            var reply = new HashMap<String, String>();
            reply.put("importId", IMPORT.toString());
            reply.put("sourceSha256", source);
            reply.put("manifestSha256", MANIFEST);
            reply.put("observation", "AFTER_DELETE_REQUEST");
            switch (requests.size()) {
                case 2 -> reply.put("sourceSha256", MANIFEST);
                case 3 -> reply.put("manifestSha256", source);
                case 4 -> reply.put("importId", UUID.randomUUID().toString());
                case 5 -> reply.put("observation", "PENDING");
                case 6 -> reply.put("locator", "unexpected");
                default -> { }
            }
            send(exchange, 200, reply);
        });
        try (var client = client(server, Duration.ofSeconds(4))) {
            var stage = client.stageImports();
            assertThatThrownBy(() -> stage.retireDisplaced(IMPORT, MANIFEST, "object-key"))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(requests).isEmpty();
            assertThat(stage.retireDisplaced(IMPORT, MANIFEST, source).observation())
                    .isEqualTo(org.pangrova.common.enums.ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
            for (int i = 0; i < 5; i++) {
                assertThatThrownBy(() -> stage.retireDisplaced(IMPORT, MANIFEST, source))
                        .isInstanceOf(PangrovaProtocolException.class);
            }
            assertThat(requests).hasSize(6).allSatisfy(request -> {
                assertThat(request.method()).isEqualTo("POST");
                assertThat(request.path()).isEqualTo(PATH + "/" + IMPORT + "/retire-displaced");
                assertThat(request.authorization()).isEqualTo("Bearer stage-fixture");
                assertThat(JsonMapperFactory.create().readTree(request.body())).isEqualTo(
                        JsonMapperFactory.create().valueToTree(Map.of("manifestSha256", MANIFEST,
                                "sourceSha256", source)));
            });
        } finally {
            server.stop(0);
        }
    }

    @Test
    void waitRejectsChangingIntentOrRegressingPositiveEvidence() throws Exception {
        for (var contradictory : List.of(
                wire(IMPORT, "PUBLISHED", 3, 3, MANIFEST, null),
                wire(IMPORT, "WRITING", 2, 1, MANIFEST, null),
                wire(IMPORT, "PUBLISHED", 2, 2, "b".repeat(64), null))) {
            var observations = new AtomicInteger();
            var server = server(exchange -> send(exchange, 200, observations.getAndIncrement() == 0
                    ? wire(IMPORT, "WRITING", 2, 2, MANIFEST, null) : contradictory));
            try (var client = client(server, Duration.ofSeconds(3))) {
                assertThatThrownBy(() -> client.stageImports().await(IMPORT, Duration.ofSeconds(2)))
                        .isInstanceOf(PangrovaProtocolException.class);
                assertThat(observations).hasValue(2);
            } finally {
                server.stop(0);
            }
        }
    }

    @Test
    void waitDeadlineDoesNotImplicitlyCancelOrReplaySlowObservation() throws Exception {
        var methods = new CopyOnWriteArrayList<String>();
        var server = server(exchange -> {
            methods.add(exchange.getRequestMethod());
            send(exchange, 200, wire(IMPORT, "WRITING", 2, 2, MANIFEST, null));
        });
        try (var client = client(server, Duration.ofSeconds(4))) {
            long started = System.nanoTime();
            assertThatThrownBy(() -> client.stageImports().await(IMPORT, Duration.ofMillis(750)))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("STAGE_IMPORT_WAIT_TIMEOUT"));
            assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(3));
            assertThat(methods).isNotEmpty().allMatch("GET"::equals);
        } finally {
            server.stop(0);
        }

        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var slowRequest = new AtomicInteger();
        var slow = server(exchange -> {
            slowRequest.incrementAndGet();
            entered.countDown();
            try {
                release.await(3, TimeUnit.SECONDS);
                send(exchange, 200, wire(IMPORT, "WRITING", 2, 2, MANIFEST, null));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        try (var client = client(slow, Duration.ofSeconds(4))) {
            long started = System.nanoTime();
            assertThatThrownBy(() -> client.stageImports().await(IMPORT, Duration.ofMillis(250)))
                    .isInstanceOf(PangrovaConnectionException.class);
            assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(2));
            assertThat(entered.await(1, TimeUnit.SECONDS)).isTrue();
            assertThat(slowRequest).hasValue(1);
        } finally {
            release.countDown();
            slow.stop(0);
        }
    }

    private static PangrovaRestClient client(HttpServer server, Duration timeout) {
        return PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                .coordinatorPort(server.getAddress().getPort()).requestTimeout(timeout)
                .authentication(ClientAuthentication.bearer("stage-fixture")).build();
    }

    private static HttpServer server(com.sun.net.httpserver.HttpHandler handler) throws IOException {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(PATH, handler);
        server.start();
        return server;
    }

    private static Map<String, Object> wire(UUID id, String state, int requested, int discovered,
            String manifest, String failure) {
        var body = new HashMap<String, Object>();
        body.put("importId", id.toString());
        body.put("state", state);
        body.put("requestedSources", requested);
        body.put("discoveredSources", discovered);
        body.put("manifestSha256", manifest);
        body.put("failureCode", failure);
        return body;
    }

    private static Request capture(HttpExchange exchange) throws IOException {
        return new Request(exchange.getRequestMethod(), exchange.getRequestURI().getPath(),
                exchange.getRequestHeaders().getFirst("Authorization"),
                exchange.getRequestHeaders().getFirst("Idempotency-Key"), exchange.getRequestBody().readAllBytes());
    }

    private static void send(HttpExchange exchange, int code, Object payload) throws IOException {
        byte[] body = JsonMapperFactory.create().writeValueAsBytes(payload);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(code, body.length);
        exchange.getResponseBody().write(body);
        exchange.close();
    }

    private record Request(String method, String path, String authorization, String idempotencyKey, byte[] body) {}
}

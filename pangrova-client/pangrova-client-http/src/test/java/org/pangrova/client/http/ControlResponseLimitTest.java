package org.pangrova.client.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.client.http.enums.HttpExchangePurpose;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.session.RetryPolicy;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Local HTTP response contracts with small explicit test limits. */
class ControlResponseLimitTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final RetryPolicy RETRY_ONCE = new RetryPolicy(1, Duration.ZERO, Duration.ZERO, 1.0);

    @Test
    void fixedProductionCapAndExactByteLimitPreserveJdkTextDecoding() throws Exception {
        assertThat(RetryableHttpExecutor.CONTROL_RESPONSE_BYTES).isEqualTo(16 * 1024 * 1024);
        byte[] payload = "café".getBytes(StandardCharsets.ISO_8859_1);
        try (var peer = new Peer();
                var owner = peer.owner(TIMEOUT)) {
            peer.server.createContext("/metadata", exchange ->
                    respond(exchange, 200, payload, false, "text/plain; charset=ISO-8859-1"));
            var executor = peer.executor(owner, RetryPolicy.NONE, payload.length, TIMEOUT);
            var result = executor.execute(peer.request("/metadata", TIMEOUT));
            assertThat(result.statusCode()).isEqualTo(200);
            assertThat(result.body()).isEqualTo("café");
        }
    }

    @Test
    void chunkedControlBodyBeyondLimitIsProtocolFailureAndNotRetried() throws Exception {
        var calls = new AtomicInteger();
        byte[] payload = "catalogs".getBytes(StandardCharsets.UTF_8);
        try (var peer = new Peer();
                var owner = peer.owner(TIMEOUT)) {
            peer.server.createContext("/metadata", exchange -> {
                if (calls.getAndIncrement() == 0) {
                    respond(exchange, 200, payload, true, "text/plain; charset=UTF-8");
                } else {
                    respond(exchange, 200, "ok".getBytes(StandardCharsets.UTF_8), false, "text/plain");
                }
            });
            var executor = peer.executor(owner, RETRY_ONCE, payload.length - 1, TIMEOUT);
            assertThatThrownBy(() -> executor.executeWithRetry(peer.request("/metadata", TIMEOUT)))
                    .isInstanceOfSatisfying(PangrovaProtocolException.class, failure -> {
                        assertThat(failure.errorCode()).isEqualTo("CONTROL_RESPONSE_LIMIT_EXCEEDED");
                        assertThat(failure.getMessage()).doesNotContain("catalogs");
                    });
            assertThat(calls).hasValue(1);
            assertThat(executor.execute(peer.request("/metadata", TIMEOUT)).body()).isEqualTo("ok");
            assertThat(calls).hasValue(2);
        }
    }

    @Test
    void boundedResponsesPreserveRetryableStatusAndSingleSubmissionSemantics() throws Exception {
        var retries = new AtomicInteger();
        var submissions = new AtomicInteger();
        byte[] small = "ok".getBytes(StandardCharsets.UTF_8);
        try (var peer = new Peer();
                var owner = peer.owner(TIMEOUT)) {
            peer.server.createContext("/status", exchange ->
                    respond(exchange, retries.getAndIncrement() == 0 ? 503 : 200, small, false, "text/plain"));
            peer.server.createContext("/submit", exchange -> {
                submissions.incrementAndGet();
                respond(exchange, 503, small, false, "text/plain");
            });
            var executor = peer.executor(owner, RETRY_ONCE, 8, TIMEOUT);
            assertThat(executor.executeWithRetry(peer.request("/status", TIMEOUT)).statusCode()).isEqualTo(200);
            assertThat(retries).hasValue(2);
            assertThat(executor.execute(peer.post("/submit", TIMEOUT)).statusCode()).isEqualTo(503);
            assertThat(submissions).hasValue(1);
        }
    }

    @Test
    void byteResponsesKeepTheirOwnLimitsAndStreamingRemainsSeparate() throws Exception {
        byte[] data = {1, 2, 3, 4};
        try (var peer = new Peer();
                var owner = peer.owner(TIMEOUT)) {
            peer.server.createContext("/file", exchange ->
                    respond(exchange, 200, data, true, "application/octet-stream"));
            HttpRequest request = peer.request("/file", TIMEOUT).request();
            assertThat(BoundedHttpExchange.bytes(owner.client(), request, data.length, TIMEOUT,
                    HttpExchangePurpose.FILE).body())
                    .containsExactly(data);
            assertThatThrownBy(() -> BoundedHttpExchange.bytes(owner.client(), request, data.length - 1,
                    TIMEOUT, HttpExchangePurpose.FILE))
                    .isInstanceOfSatisfying(PangrovaProtocolException.class, error ->
                            assertThat(error.errorCode()).isEqualTo("CONTROL_RESPONSE_LIMIT_EXCEEDED"));
            try (var stream = BoundedHttpExchange.stream(owner.client(), request, TIMEOUT,
                    HttpExchangePurpose.FILE).body()) {
                assertThat(stream.readNBytes(data.length)).containsExactly(data);
            }
        }
    }

    @Test
    void ordinaryControlResponseStillAcceptsTimeoutBeyondSignedLongNanoseconds() throws Exception {
        Duration timeout = Duration.ofNanos(Long.MAX_VALUE).plusNanos(1);
        try (var peer = new Peer();
                var owner = peer.owner(timeout)) {
            peer.server.createContext("/status", exchange ->
                    respond(exchange, 200, new byte[]{'o', 'k'}, false, "text/plain"));
            var executor = peer.executor(owner, RetryPolicy.NONE, 8, timeout);
            assertThat(executor.execute(peer.request("/status", timeout)).body()).isEqualTo("ok");
        }
    }

    private static void respond(HttpExchange exchange, int status, byte[] data, boolean chunked, String contentType)
            throws IOException {
        try (exchange) {
            exchange.getResponseHeaders().set("Content-Type", contentType);
            exchange.sendResponseHeaders(status, chunked ? 0 : data.length);
            if (chunked && data.length > 1) {
                exchange.getResponseBody().write(data, 0, 1);
                exchange.getResponseBody().flush();
                exchange.getResponseBody().write(data, 1, data.length - 1);
            } else {
                exchange.getResponseBody().write(data);
            }
        }
    }

    private static final class Peer implements AutoCloseable {
        private final HttpServer server;
        private final EndpointSelector routing;

        private Peer() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.start();
            routing = new EndpointSelector(List.of("127.0.0.1:" + server.getAddress().getPort()), "http");
        }

        private RestHttpClientOwner owner(Duration timeout) {
            var config = new PangrovaRestClientConfig("127.0.0.1", server.getAddress().getPort(), timeout, timeout);
            return RestHttpClientOwner.create(config, HttpClient.newBuilder().connectTimeout(timeout).build());
        }

        private RetryableHttpExecutor executor(RestHttpClientOwner owner, RetryPolicy retry, int limit,
                                               Duration timeout) {
            return new RetryableHttpExecutor(owner, retry, routing, timeout, limit);
        }

        private EndpointSelector.SelectedRequest request(String path, Duration timeout) {
            var selected = routing.current();
            var request = HttpRequest.newBuilder(URI.create(selected.baseUrl() + path)).timeout(timeout).GET().build();
            return routing.bind(selected, request);
        }

        private EndpointSelector.SelectedRequest post(String path, Duration timeout) {
            var selected = routing.current();
            var request = HttpRequest.newBuilder(URI.create(selected.baseUrl() + path)).timeout(timeout)
                    .POST(HttpRequest.BodyPublishers.noBody()).build();
            return routing.bind(selected, request);
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}

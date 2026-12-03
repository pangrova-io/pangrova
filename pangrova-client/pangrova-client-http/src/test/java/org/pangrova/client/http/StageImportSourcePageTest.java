package org.pangrova.client.http;

import org.pangrova.common.enums.StageImportState;
import org.pangrova.common.enums.StageImportSourcePhase;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.stage.StageImportSource;
import org.pangrova.common.client.stage.StageImportSourcePage;
import org.pangrova.common.enums.StageDiscoveryFailureCode;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StageImportSourcePageTest {
    private static final UUID IMPORT = UUID.randomUUID();
    private static final String PATH = "/v1/stage-imports/" + IMPORT + "/sources";
    private static final String SHA = "a".repeat(64);
    private static final String CONTENT = "b".repeat(64);

    @Test
    void exactPageAndLazyIterationPreserveLiveProgressAndUtf16Order() throws Exception {
        var queries = new CopyOnWriteArrayList<String>();
        var server = server(exchange -> {
            assertThat(exchange.getRequestMethod()).isEqualTo("GET");
            assertThat(exchange.getRequestURI().getPath()).isEqualTo(PATH);
            assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isEqualTo("Bearer source-fixture");
            queries.add(exchange.getRequestURI().getQuery());
            if (exchange.getRequestURI().getQuery().equals("offset=0&limit=2")) {
                send(exchange, page(status("DISCOVERING", 3, 2, null), 0, 2, List.of(
                        source(0, "a.txt", "DISCOVERED", SHA, 7L, null, null),
                        pending(1, "\uD83D\uDE00.png"))));
            } else if (exchange.getRequestURI().getQuery().equals("offset=2&limit=2")) {
                send(exchange, page(status("PREPARING", 3, 3, SHA), 2, null, List.of(
                        source(2, "\uE000.txt", "VERIFIED", SHA, 9L, CONTENT, "text/plain"))));
            } else {
                throw new AssertionError("Unexpected page");
            }
        });
        try (var client = client(server)) {
            var stage = client.stageImports();
            var first = stage.sourcePage(IMPORT, 0, 2);
            assertThat(first.offset()).isZero();
            assertThat(first.nextOffset()).isEqualTo(2);
            assertThat(first.status().discoveredSources()).isEqualTo(2);
            assertThat(first.sources()).extracting(StageImportSource::ordinal).containsExactly(0, 1);
            assertThat(first.sources().get(0).sourceSha256()).isEqualTo(SHA);
            assertThatThrownBy(() -> first.sources().clear()).isInstanceOf(UnsupportedOperationException.class);

            var lazy = stage.sources(IMPORT, 2);
            assertThat(queries).hasSize(1);
            var early = lazy.iterator();
            assertThat(queries).hasSize(1);
            assertThat(early.hasNext()).isTrue();
            assertThat(early.hasNext()).isTrue();
            assertThat(early.next().relativePath()).isEqualTo("a.txt");
            assertThat(queries).hasSize(2);

            var cursor = lazy.iterator();
            assertThat(cursor.next().relativePath()).isEqualTo("a.txt");
            assertThat(cursor.next().relativePath()).isEqualTo("\uD83D\uDE00.png");
            assertThat(queries).hasSize(3);
            var last = cursor.next();
            assertThat(last.relativePath()).isEqualTo("\uE000.txt");
            assertThat(last.phase()).isEqualTo(StageImportSourcePhase.VERIFIED);
            assertThat(last.contentSha256()).isEqualTo(CONTENT);
            assertThat(last.mimeType()).isEqualTo("text/plain");
            assertThat(cursor.hasNext()).isFalse();
            assertThatThrownBy(cursor::next).isInstanceOf(NoSuchElementException.class);
            assertThat(queries).containsExactly("offset=0&limit=2", "offset=0&limit=2",
                    "offset=0&limit=2", "offset=2&limit=2");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void defaultAndTerminalEmptyPageUseExactContinuation() throws Exception {
        var expected = new AtomicInteger();
        var server = server(exchange -> {
            int call = expected.getAndIncrement();
            if (call == 0) {
                assertThat(exchange.getRequestURI().getQuery()).isEqualTo("offset=0&limit=64");
                send(exchange, page(status("PUBLISHED", 1, 1, SHA), 0, null, List.of(
                        source(0, "one.txt", "PUBLISHED", SHA, 4L, CONTENT, "text/plain"))));
            } else {
                assertThat(exchange.getRequestURI().getQuery()).isEqualTo("offset=1&limit=64");
                send(exchange, page(status("PUBLISHED", 1, 1, SHA), 1, null, List.of()));
            }
        });
        try (var client = client(server)) {
            var stage = client.stageImports();
            var first = stage.sourcePage(IMPORT);
            assertThat(first.status().state()).isEqualTo(StageImportState.PUBLISHED);
            assertThat(first.sources()).hasSize(1);
            assertThat(first.nextOffset()).isNull();
            var end = stage.sourcePage(IMPORT, 1, StageImportSourcePage.DEFAULT_PAGE_SIZE);
            assertThat(end.sources()).isEmpty();
            assertThat(end.nextOffset()).isNull();
            assertThat(expected).hasValue(2);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void observedDiscoveryRejectionDoesNotFabricatePositiveSourceEvidence() throws Exception {
        for (var code : StageDiscoveryFailureCode.values()) {
            var failure = status("FAILED", 2, 0, null);
            failure.put("failureCode", code.name());
            var rejected = pending(0, "a.txt");
            rejected.put("discoveryFailureCode", code.name());
            var unattempted = pending(1, "b.txt");
            var server = server(exchange -> send(exchange, page(failure, 0, null, List.of(rejected, unattempted))));
            try (var client = client(server)) {
                var sources = client.stageImports().sourcePage(IMPORT, 0, 2);
                assertThat(sources.status().discoveredSources()).isZero();
                var first = sources.sources().get(0);
                assertThat(first.phase()).isEqualTo(StageImportSourcePhase.DISCOVERY_PENDING);
                assertThat(first.discoveryFailureCode()).isEqualTo(code);
                assertThat(first.sourceSha256()).isNull();
                assertThat(first.sizeBytes()).isNull();
                assertThat(sources.sources().get(1).discoveryFailureCode()).isNull();
            } finally {
                server.stop(0);
            }
        }
    }

    @Test
    void rejectsDiscoveryFailureOnPositiveEvidenceOrUnrecognizedCode() throws Exception {
        var positive = source(0, "a.txt", "DISCOVERED", SHA, 1L, null, null);
        positive.put("discoveryFailureCode", "STAGE_SOURCE_SIZE_MISMATCH");
        var unknown = pending(0, "a.txt");
        unknown.put("discoveryFailureCode", "UNRECOGNIZED_CODE");
        for (var row : List.of(positive, unknown)) {
            var server = server(exchange -> send(exchange, page(status("DISCOVERING", 1, 1, null),
                    0, null, List.of(row))));
            try (var client = client(server)) {
                assertThatThrownBy(() -> client.stageImports().sourcePage(IMPORT, 0, 1))
                        .isInstanceOf(PangrovaProtocolException.class);
            } finally {
                server.stop(0);
            }
        }
    }

    @Test
    void rejectionRequiresExplicitFieldAndPreManifestFailureStatus() throws Exception {
        var missing = pending(0, "a.txt");
        missing.remove("discoveryFailureCode");
        var mismatched = pending(0, "a.txt");
        mismatched.put("discoveryFailureCode", "STAGE_SOURCE_VERSION_CHANGED");
        var failed = status("FAILED", 1, 0, SHA);
        failed.put("failureCode", "STAGE_SOURCE_VERSION_CHANGED");
        var fullyDiscovered = status("FAILED", 1, 1, null);
        fullyDiscovered.put("failureCode", "STAGE_SOURCE_VERSION_CHANGED");
        for (var invalid : List.of(page(status("DISCOVERING", 1, 0, null), 0, null, List.of(missing)),
                page(failed, 0, null, List.of(mismatched)),
                page(fullyDiscovered, 0, null, List.of(mismatched)))) {
            var server = server(exchange -> send(exchange, invalid));
            try (var client = client(server)) {
                assertThatThrownBy(() -> client.stageImports().sourcePage(IMPORT))
                        .isInstanceOf(PangrovaProtocolException.class);
            } finally {
                server.stop(0);
            }
        }
    }

    @Test
    void terminalTraversalRequiresOneRejectionButLateFailureMayBelongToConsumedPage() throws Exception {
        var failure = status("FAILED", 2, 0, null);
        failure.put("failureCode", "STAGE_SOURCE_SIZE_MISMATCH");
        var first = pending(0, "a.txt");
        var second = pending(1, "b.txt");
        for (boolean terminalFromStart : List.of(true, false)) {
            var server = server(exchange -> {
                boolean firstPage = exchange.getRequestURI().getQuery().startsWith("offset=0&");
                var observed = firstPage && !terminalFromStart ? status("DISCOVERING", 2, 0, null) : failure;
                send(exchange, page(observed, firstPage ? 0 : 1, firstPage ? 1 : null,
                        List.of(firstPage ? first : second)));
            });
            try (var client = client(server)) {
                var iterator = client.stageImports().sources(IMPORT, 1).iterator();
                assertThat(iterator.next().relativePath()).isEqualTo("a.txt");
                if (terminalFromStart) {
                    assertThatThrownBy(iterator::hasNext).isInstanceOf(PangrovaProtocolException.class);
                } else {
                    assertThat(iterator.next().relativePath()).isEqualTo("b.txt");
                    assertThat(iterator.hasNext()).isFalse();
                }
            } finally {
                server.stop(0);
            }
        }
    }

    @Test
    void rejectsMultipleSourceRejectionsAcrossLivePages() throws Exception {
        var failure = status("FAILED", 2, 0, null);
        failure.put("failureCode", "STAGE_SOURCE_VERSION_CHANGED");
        var first = pending(0, "a.txt");
        var second = pending(1, "b.txt");
        first.put("discoveryFailureCode", "STAGE_SOURCE_VERSION_CHANGED");
        second.put("discoveryFailureCode", "STAGE_SOURCE_VERSION_CHANGED");
        var server = server(exchange -> {
            boolean firstPage = exchange.getRequestURI().getQuery().startsWith("offset=0&");
            send(exchange, page(failure, firstPage ? 0 : 1, firstPage ? 1 : null,
                    List.of(firstPage ? first : second)));
        });
        try (var client = client(server)) {
            var iterator = client.stageImports().sources(IMPORT, 1).iterator();
            assertThat(iterator.next().discoveryFailureCode())
                    .isEqualTo(StageDiscoveryFailureCode.STAGE_SOURCE_VERSION_CHANGED);
            assertThatThrownBy(iterator::hasNext).isInstanceOf(PangrovaProtocolException.class);
            assertThat(iterator.hasNext()).isFalse();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void rejectsInvalidLocalBoundsWithoutRequest() throws Exception {
        var calls = new AtomicInteger();
        var server = server(exchange -> {
            calls.incrementAndGet();
            send(exchange, Map.of());
        });
        try (var client = client(server)) {
            var stage = client.stageImports();
            for (int[] bounds : List.of(new int[]{-1, 1}, new int[]{4097, 1}, new int[]{0, 0}, new int[]{0, 129})) {
                assertThatThrownBy(() -> stage.sourcePage(IMPORT, bounds[0], bounds[1]))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> stage.sources(IMPORT, 129)).isInstanceOf(IllegalArgumentException.class);
            assertThat(calls).hasValue(0);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void rejectsMalformedPageAndPhaseEvidence() throws Exception {
        var first = pending(0, "a.txt");
        var second = pending(1, "b.txt");
        var invalid = new ArrayList<Map<String, Object>>();
        invalid.add(page(status("DISCOVERING", 2, 0, null), 1, null, List.of(second)));
        invalid.add(page(status("DISCOVERING", 2, 0, null), 0, 1, List.of(first, second)));
        invalid.add(page(status("DISCOVERING", 2, 0, null), 0, 1, List.of(first)));
        invalid.add(page(status("DISCOVERING", 2, 0, null), 0, null, List.of(second, first)));
        invalid.add(page(status("DISCOVERING", 2, 0, null), 0, null, List.of(pending(0, "z.txt"), second)));
        invalid.add(page(status("DISCOVERING", 2, 0, null), 0, null, List.of(
                source(0, "a.txt", "DISCOVERED", SHA, 1L, null, null), second)));
        invalid.add(page(status("DISCOVERING", 2, 1, null), 0, null, List.of(first, second)));
        invalid.add(page(status("DISCOVERING", 2, 1, null), 0, null, List.of(
                source(0, "a.txt", "DISCOVERED", SHA, "1", null, null), second)));
        invalid.add(page(status("DISCOVERING", 2, 1, null), 0, null, List.of(
                source(0, "a.txt", "DISCOVERED", SHA, 1.5, null, null), second)));
        invalid.add(page(status("DISCOVERING", 2, 1, null), 0, null, List.of(
                source(0, "a.txt", "PREPARED", SHA, 1L, CONTENT, "text/plain"), second)));
        invalid.add(page(status("DISCOVERING", 2, 1, null), 0, null, List.of(
                source(0, "a.txt", "VERIFIED", SHA, 1L, null, null), second)));
        invalid.add(page(status("DISCOVERING", 2, 1, null), 0, null, List.of(
                source(0, "a.txt", "PUBLISHED", SHA, 1L, CONTENT, "text/plain"), second)));
        invalid.add(page(status("PUBLISHED", 2, 2, SHA), 0, null, List.of(
                source(0, "a.txt", "VERIFIED", SHA, 1L, CONTENT, "text/plain"),
                source(1, "b.txt", "PUBLISHED", SHA, 1L, CONTENT, "text/plain"))));
        var wrongStatus = status("DISCOVERING", 2, 0, null);
        wrongStatus.put("importId", UUID.randomUUID().toString());
        invalid.add(page(wrongStatus, 0, null, List.of(first, second)));

        var queue = new java.util.concurrent.ConcurrentLinkedQueue<>(invalid);
        var server = server(exchange -> send(exchange, queue.remove()));
        try (var client = client(server)) {
            for (int i = 0; i < invalid.size(); i++) {
                assertThatThrownBy(() -> client.stageImports().sourcePage(IMPORT, 0, 2))
                        .isInstanceOf(PangrovaProtocolException.class);
            }
            assertThat(queue).isEmpty();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void rejectsCrossPageRegressingEvidenceAndDoesNotRetryFailedIterator() throws Exception {
        Map<String, Object> first = page(status("PREPARING", 2, 2, SHA), 0, 1,
                List.of(source(0, "a.txt", "DISCOVERED", SHA, 1L, null, null)));
        for (Map<String, Object> next : List.of(
                page(status("DISCOVERING", 2, 1, null), 1, null, List.of(pending(1, "b.txt"))),
                page(status("PREPARING", 2, 2, CONTENT), 1, null,
                        List.of(source(1, "b.txt", "DISCOVERED", SHA, 1L, null, null))),
                page(status("PREPARING", 2, 2, SHA), 1, null,
                        List.of(source(1, "a.txt", "DISCOVERED", SHA, 1L, null, null))),
                page(status("PREPARING", 3, 3, SHA), 1, 2,
                        List.of(source(1, "b.txt", "DISCOVERED", SHA, 1L, null, null))))) {
            var calls = new AtomicInteger();
            var server = server(exchange -> send(exchange, calls.getAndIncrement() == 0 ? first : next));
            try (var client = client(server)) {
                var iterator = client.stageImports().sources(IMPORT, 1).iterator();
                assertThat(iterator.next().relativePath()).isEqualTo("a.txt");
                assertThatThrownBy(iterator::hasNext).isInstanceOf(PangrovaProtocolException.class);
                assertThat(iterator.hasNext()).isFalse();
                assertThat(calls).hasValue(2);
            } finally {
                server.stop(0);
            }
        }
    }

    @Test
    void permitsLegitimateCancellationConvergenceButNotTerminalRegression() throws Exception {
        var calls = new AtomicInteger();
        var server = server(exchange -> {
            if (calls.getAndIncrement() == 0) {
                send(exchange, page(status("CANCEL_REQUESTED", 2, 0, null), 0, 1, List.of(pending(0, "a.txt"))));
            } else {
                send(exchange, page(status("ABORTED", 2, 0, null), 1, null, List.of(pending(1, "b.txt"))));
            }
        });
        try (var client = client(server)) {
            assertThat(client.stageImports().sources(IMPORT, 1))
                    .extracting(StageImportSource::relativePath).containsExactly("a.txt", "b.txt");
            assertThat(calls).hasValue(2);
        } finally {
            server.stop(0);
        }

        var transitions = new AtomicInteger();
        var invalid = server(exchange -> {
            if (transitions.getAndIncrement() == 0) {
                send(exchange, page(status("PUBLISHED", 2, 2, SHA), 0, 1, List.of(
                        source(0, "a.txt", "PUBLISHED", SHA, 1L, CONTENT, "text/plain"))));
            } else {
                send(exchange, page(status("ABORTED", 2, 2, SHA), 1, null, List.of(
                        source(1, "b.txt", "JOINED", SHA, 1L, CONTENT, "text/plain"))));
            }
        });
        try (var client = client(invalid)) {
            var cursor = client.stageImports().sources(IMPORT, 1).iterator();
            assertThat(cursor.next().phase()).isEqualTo(StageImportSourcePhase.PUBLISHED);
            assertThatThrownBy(cursor::hasNext).isInstanceOf(PangrovaProtocolException.class);
            assertThat(cursor.hasNext()).isFalse();
            assertThat(transitions).hasValue(2);
        } finally {
            invalid.stop(0);
        }
    }

    @Test
    void enumeratesMaximumLogicalIntentInBoundedPages() throws Exception {
        var calls = new AtomicInteger();
        int total = StageSourceSelection.MAX_SOURCES;
        int pageSize = StageImportSourcePage.MAX_PAGE_SIZE;
        var server = server(exchange -> {
            int offset = calls.getAndIncrement() * pageSize;
            assertThat(exchange.getRequestURI().getQuery()).isEqualTo("offset=" + offset + "&limit=" + pageSize);
            var sources = new ArrayList<Map<String, Object>>();
            int end = Math.min(total, offset + pageSize);
            for (int i = offset; i < end; i++) {
                sources.add(pending(i, String.format(Locale.ROOT, "source-%04d.txt", i)));
            }
            send(exchange, page(status("DISCOVERING", total, 0, null), offset, end < total ? end : null, sources));
        });
        try (var client = client(server)) {
            int observed = 0;
            for (var source : client.stageImports().sources(IMPORT, pageSize)) {
                assertThat(source.ordinal()).isEqualTo(observed++);
            }
            assertThat(observed).isEqualTo(total);
            assertThat(calls).hasValue(total / pageSize);
        } finally {
            server.stop(0);
        }
    }

    private static PangrovaRestClient client(HttpServer server) {
        return PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                .coordinatorPort(server.getAddress().getPort()).requestTimeout(Duration.ofSeconds(3))
                .authentication(ClientAuthentication.bearer("source-fixture")).build();
    }

    private static HttpServer server(com.sun.net.httpserver.HttpHandler handler) throws IOException {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(PATH, handler);
        server.start();
        return server;
    }

    private static Map<String, Object> status(String state, int requested, int discovered, String manifest) {
        var fields = new HashMap<String, Object>();
        fields.put("importId", IMPORT.toString());
        fields.put("state", state);
        fields.put("requestedSources", requested);
        fields.put("discoveredSources", discovered);
        fields.put("manifestSha256", manifest);
        fields.put("failureCode", null);
        return fields;
    }

    private static Map<String, Object> pending(int ordinal, String path) {
        return source(ordinal, path, "DISCOVERY_PENDING", null, null, null, null);
    }

    private static Map<String, Object> source(int ordinal, String path, String phase,
            String sourceSha, Object size, String content, String mime) {
        var fields = new HashMap<String, Object>();
        fields.put("ordinal", ordinal);
        fields.put("relativePath", path);
        fields.put("phase", phase);
        fields.put("sourceSha256", sourceSha);
        fields.put("sizeBytes", size);
        fields.put("contentSha256", content);
        fields.put("mimeType", mime);
        fields.put("discoveryFailureCode", null);
        return fields;
    }

    private static Map<String, Object> page(Map<String, Object> status, int offset, Integer next,
            List<Map<String, Object>> sources) {
        var fields = new HashMap<String, Object>();
        fields.put("status", status);
        fields.put("offset", offset);
        fields.put("nextOffset", next);
        fields.put("sources", sources);
        return fields;
    }

    private static void send(HttpExchange exchange, Object payload) throws IOException {
        byte[] body = JsonMapperFactory.create().writeValueAsBytes(payload);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, body.length);
        exchange.getResponseBody().write(body);
        exchange.close();
    }
}

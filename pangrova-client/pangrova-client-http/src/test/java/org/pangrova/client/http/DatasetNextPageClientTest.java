package org.pangrova.client.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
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
import org.pangrova.common.client.dataset.DatasetPage;
import org.pangrova.common.client.dataset.DatasetPhysicalCheckpoint;
import org.pangrova.common.client.dataset.DatasetPhysicalRead;
import org.pangrova.common.client.dataset.DatasetRangeRequest;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.dataset.DatasetVersionStatus;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.enums.DatasetReadCapability;
import org.pangrova.common.enums.DatasetReadStrategy;
import org.pangrova.common.client.dataset.DatasetVersionStatus.SourceVersion;
import org.pangrova.common.enums.DatasetVersionState;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetNextPageClientTest {
    private static final String PATH = "/v1/training-datasets/next-page";
    private static final DatasetVersionId ID = new DatasetVersionId(
            "lake data", "training", "samples", 9_007_199_254_740_993L);
    private static final long START = 9_007_199_254_740_993L;
    private static final long STOP = START + 5;
    private static final String DIGEST = "a".repeat(64);
    private static final String TOKEN = "fixture-dataset-token";
    private static final String MEMBERS = "/v1/training-datasets/lake%20data/training/samples/versions/"
            + ID.version() + "/physical-members";
    private static final String PHYSICAL_PLAN = "b".repeat(64);
    private static final List<String> MEMBER_IDS = List.of("1".repeat(64), "2".repeat(64), "3".repeat(64));
    private static final List<String> PROJECTION = List.of("媒体", "id");

    @TempDir
    Path directory;

    @Test
    void authenticatedTlsDiscoversContiguousPrefixesWithExact64BitWire() throws Exception {
        var paths = new CopyOnWriteArrayList<String>();
        var requests = new CopyOnWriteArrayList<JsonNode>();
        var authorization = new CopyOnWriteArrayList<String>();
        try (var authority = new TestTlsAuthority(directory)) {
            var identity = authority.issue("dataset-page-rest", "localhost", false);
            var store = directory.resolve("dataset-page.jks");
            TestHttpsEndpoint.writeTrustStore(store, authority.root(), "fixture-password".toCharArray());
            var server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(authority.root(), identity)));
            server.createContext("/v1/training-datasets", exchange -> {
                paths.add(exchange.getRequestMethod() + " " + exchange.getRequestURI().getRawPath());
                authorization.add(exchange.getRequestHeaders().getFirst("Authorization"));
                if ("GET".equals(exchange.getRequestMethod())) {
                    send(exchange, 200, versionWire(Instant.now().plusSeconds(60).toEpochMilli()));
                } else {
                    JsonNode body = read(exchange);
                    requests.add(body);
                    long end = Math.min(body.get("start").longValue() + 3, body.get("stop").longValue());
                    send(exchange, 200, Map.of("range", body, "pageStop", end,
                            "fullObjectBytes", DatasetPage.MAX_FULL_OBJECT_BYTES,
                            "objectCount", DatasetPage.MAX_OBJECT_COUNT));
                }
            });
            server.start();
            try (var rest = PangrovaRestClient.builder().coordinatorHost("localhost")
                    .coordinatorPort(server.getAddress().getPort()).useTls(true).trustStorePath(store.toString())
                    .trustStorePassword("fixture-password").bearerToken(TOKEN).build()) {
                var datasets = rest.trainingDatasets();
                var status = datasets.versionStatus(ID);
                var request = new DatasetRangeRequest(status, START, STOP, PROJECTION);
                var first = datasets.nextPage(request);
                assertThat(first.request()).isEqualTo(new DatasetRangeRequest(status, START, START + 3, PROJECTION));
                assertThat(first.fullObjectBytes()).isEqualTo(DatasetPage.MAX_FULL_OBJECT_BYTES);
                assertThat(first.objectCount()).isEqualTo(DatasetPage.MAX_OBJECT_COUNT);
                var second = datasets.nextPage(new DatasetRangeRequest(status, first.request().stop(), STOP, PROJECTION));
                assertThat(second.request()).isEqualTo(new DatasetRangeRequest(status, START + 3, STOP, PROJECTION));
            } finally {
                server.stop(0);
            }
        }
        assertThat(paths).containsExactly("GET /v1/training-datasets/lake%20data/training/samples/versions/" + ID.version(),
                "POST " + PATH, "POST " + PATH);
        assertThat(authorization).containsOnly("Bearer " + TOKEN);
        assertThat(requests).containsExactly(rangeWire(START, STOP), rangeWire(START + 3, STOP));
    }

    @Test
    void lazyMetadataIteratorPlansExactlyThreeContiguousPagesWithoutReadLease() throws Exception {
        var requests = new CopyOnWriteArrayList<JsonNode>();
        var server = server(exchange -> {
            var body = read(exchange);
            requests.add(body);
            long end = Math.min(body.get("start").longValue() + 2, body.get("stop").longValue());
            send(exchange, 200, Map.of("range", body, "pageStop", end,
                    "fullObjectBytes", 256L, "objectCount", 1));
        });
        try (var rest = rest(server, Duration.ofSeconds(5))) {
            var request = request();
            var pages = rest.trainingDatasets().iteratePages(request, Duration.ofSeconds(5));
            assertThat(pages.hasNext()).isTrue();
            assertThat(pages.hasNext()).isTrue();
            assertThat(requests).isEmpty();
            long start = START;
            for (long stop : List.of(START + 2, START + 4, STOP)) {
                assertThat(pages.hasNext()).isTrue();
                var page = pages.next();
                assertThat(page.request()).isEqualTo(new DatasetRangeRequest(
                        request.versionStatus(), start, stop, PROJECTION));
                assertThat(page.fullObjectBytes()).isEqualTo(256L);
                assertThat(page.objectCount()).isEqualTo(1);
                start = stop;
            }
            assertThat(pages.hasNext()).isFalse();
            assertThat(requests).containsExactly(rangeWire(START, STOP),
                    rangeWire(START + 2, STOP), rangeWire(START + 4, STOP));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void logicalPageIteratorDoesNotAdvanceOnAValidReplyPastItsSharedDeadline() throws Exception {
        var requests = new CopyOnWriteArrayList<JsonNode>();
        var server = server(exchange -> {
            var body = read(exchange);
            requests.add(body);
            long end = Math.min(body.get("start").longValue() + 3, body.get("stop").longValue());
            send(exchange, 200, Map.of("range", body, "pageStop", end, "fullObjectBytes", 256L, "objectCount", 1));
        });
        var timeout = Duration.ofSeconds(5);
        var observation = new QueryObservation(Duration.ofSeconds(3));
        var pause = new AtomicBoolean();
        var retry = new RetryPolicy(1, Duration.ZERO, Duration.ZERO, 1.0);
        int port = server.getAddress().getPort();
        var config = new PangrovaRestClientConfig("127.0.0.1", port, timeout, timeout, false,
                null, null, null, retry, null, 1, null);
        try (var owner = RestHttpClientOwner.create(config, null)) {
            var routing = new EndpointSelector(List.of("127.0.0.1:" + port), "http");
            var mapper = JsonMapperFactory.create();
            var transport = new DatasetTransport(routing, new RetryableHttpExecutor(owner, retry, routing, timeout),
                    new RestResponseHandler(mapper), timeout, request -> {
                        if (pause.compareAndSet(true, false)) waitForObservationExpiry(observation);
                    }, (body, path) -> {
                        try {
                            return mapper.writeValueAsBytes(body);
                        } catch (IOException failure) {
                            throw new AssertionError(failure);
                        }
                    });
            var datasets = new DatasetClient(transport, new DatasetClient.ReadAccess(null, null, null, null, null));
            var request = request();
            var pages = datasets.iteratePages(request, observation);
            assertThat(pages.next().request().stop()).isEqualTo(START + 3);
            // Delay only the continuating original request after its HTTP budget is calculated.
            // The server still returns an ordinary exact, final page, with no read lease or malformed fields.
            pause.set(true);
            assertThatThrownBy(pages::next).isInstanceOf(PangrovaClientException.class)
                    .satisfies(error -> assertThat(((PangrovaClientException) error).errorCode())
                            .isEqualTo("QUERY_STATUS_DEADLINE_EXCEEDED"));
            assertThat(pages.hasNext()).isTrue();
            assertThat(requests).containsExactly(rangeWire(START, STOP), rangeWire(START + 3, STOP));
            assertThat(datasets.nextPage(new DatasetRangeRequest(request.versionStatus(), START + 3, STOP, PROJECTION))
                    .request().stop()).isEqualTo(STOP);
            assertThat(requests).hasSize(3);
        } finally {
            server.stop(0);
        }
    }

    private static void waitForObservationExpiry(QueryObservation observation) {
        while (true) {
            try {
                observation.checkActive();
            } catch (PangrovaClientException failure) {
                assertThat(failure.errorCode()).isEqualTo("QUERY_STATUS_DEADLINE_EXCEEDED");
                return;
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
        }
    }

    @Test
    void lazyPhysicalDiscoveryResumesExactShortPagesAndNeverOpensARead() throws Exception {
        var requests = new CopyOnWriteArrayList<JsonNode>();
        var server = physicalServer(exchange -> {
            var body = read(exchange);
            requests.add(body);
            var after = body.path("after");
            int index = after.isNull() ? 0 : MEMBER_IDS.indexOf(after.path("lastMemberId").asText()) + 1;
            send(exchange, 200, physicalPage(index));
        });
        try (var rest = rest(server, Duration.ofSeconds(5))) {
            var datasets = rest.trainingDatasets();
            var version = physicalVersion();
            var initial = datasets.iteratePhysicalMembers(version, null, 2, Duration.ofSeconds(5));
            assertThat(initial.hasNext()).isTrue();
            assertThat(initial.hasNext()).isTrue();
            assertThat(requests).isEmpty();
            var first = initial.next();
            assertThat(first.members()).containsExactly(new DatasetPhysicalCheckpoint(PHYSICAL_PLAN,
                    MEMBER_IDS.get(0), -1, false));
            assertThat(initial.hasNext()).isTrue();
            assertThat(requests).hasSize(1);
            try {
                Thread.currentThread().interrupt();
                assertThatThrownBy(initial::next).isInstanceOf(PangrovaClientException.class)
                        .satisfies(error -> assertThat(((PangrovaClientException) error).errorCode())
                                .isEqualTo("QUERY_OBSERVATION_INTERRUPTED"));
            } finally {
                Thread.interrupted();
            }
            assertThat(requests).hasSize(1);

            var resumed = datasets.iteratePhysicalMembers(version, first.next().orElseThrow(), 2,
                    Duration.ofSeconds(5));
            assertThat(resumed.next().members().get(0).memberId()).isEqualTo(MEMBER_IDS.get(1));
            assertThat(resumed.hasNext()).isTrue();
            var last = resumed.next();
            assertThat(last.members().get(0).memberId()).isEqualTo(MEMBER_IDS.get(2));
            assertThat(last.next()).isEmpty();
            assertThat(resumed.hasNext()).isFalse();
            assertThatThrownBy(resumed::next).isInstanceOf(java.util.NoSuchElementException.class);
            assertThat(requests).hasSize(3);
            assertThat(requests.get(0).path("after").isNull()).isTrue();
            for (int index = 1; index < requests.size(); index++) {
                var cursor = requests.get(index).path("after");
                assertThat(cursor.path("planSha256").asText()).isEqualTo(PHYSICAL_PLAN);
                assertThat(cursor.path("lastMemberId").asText()).isEqualTo(MEMBER_IDS.get(index - 1));
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void physicalDiscoverySharesDeadlineAcrossPagesAndReportsEmptyEnd() throws Exception {
        var calls = new AtomicInteger();
        var server = physicalServer(exchange -> {
            read(exchange);
            int call = calls.incrementAndGet();
            send(exchange, 200, physicalPage(call == 1 ? 0 : MEMBER_IDS.size()));
        });
        try (var rest = rest(server, Duration.ofSeconds(5))) {
            var datasets = rest.trainingDatasets();
            var version = physicalVersion();
            var budget = Duration.ofSeconds(2);
            var pages = datasets.iteratePhysicalMembers(version, null, 2, budget);
            var first = pages.next();
            assertThat(first.next()).isPresent();
            TimeUnit.MILLISECONDS.sleep(budget.toMillis() + 20);
            assertThatThrownBy(pages::next).isInstanceOf(PangrovaClientException.class)
                    .satisfies(error -> assertThat(((PangrovaClientException) error).errorCode())
                            .isEqualTo("QUERY_STATUS_DEADLINE_EXCEEDED"));
            assertThat(calls).hasValue(1);

            var empty = datasets.iteratePhysicalMembers(version, null, 2, Duration.ofSeconds(5));
            assertThat(empty.next().members()).isEmpty();
            assertThat(empty.hasNext()).isFalse();
            assertThat(calls).hasValue(2);
        } finally {
            server.stop(0);
        }
    }

    private static HttpServer physicalServer(HttpHandler handler) throws IOException {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/training-datasets", exchange -> {
            assertThat(exchange.getRequestMethod()).isEqualTo("POST");
            assertThat(exchange.getRequestURI().getRawPath()).isEqualTo(MEMBERS);
            handler.handle(exchange);
        });
        server.start();
        return server;
    }

    private static ObjectNode physicalPage(int index) {
        var page = JsonMapperFactory.create().createObjectNode();
        page.put("manifestSha256", DIGEST);
        page.put("planSha256", PHYSICAL_PLAN);
        var members = page.putArray("checkpointTokens");
        if (index < MEMBER_IDS.size()) {
            members.add(new DatasetPhysicalCheckpoint(PHYSICAL_PLAN, MEMBER_IDS.get(index), -1, false).token());
        }
        if (index + 1 < MEMBER_IDS.size()) page.put("nextMemberId", MEMBER_IDS.get(index));
        else page.putNull("nextMemberId");
        return page;
    }

    private static DatasetVersionStatus physicalVersion() {
        return new DatasetVersionStatus(ID, DatasetVersionState.PUBLISHED, DatasetReadStrategy.SNAPSHOT,
                DatasetReadCapability.SNAPSHOT_SQL, DIGEST, DIGEST, PROJECTION, null, null, null,
                Instant.now().plusSeconds(60).toEpochMilli(), null, null,
                List.of(new SourceVersion("lake.raw.first", "ICEBERG", "1"),
                        new SourceVersion("lake.raw.second", "LANCE", "2")),
                new DatasetPhysicalRead(DatasetPhysicalRead.CONTRACT_VERSION, null, 128));
    }

    @Test
    void validatesProjectionAndExactPublishedMaterializationBeforeAnyExchange() throws Exception {
        var columns = new ArrayList<>(PROJECTION);
        var status = status(DatasetVersionState.PUBLISHED, DatasetReadStrategy.MATERIALIZED, Instant.now().plusSeconds(60));
        var request = new DatasetRangeRequest(status, START, STOP, columns);
        columns.clear();
        assertThat(request.columns()).containsExactlyElementsOf(PROJECTION);
        assertThatThrownBy(() -> request.columns().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> new DatasetRangeRequest(status, START, START, PROJECTION))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DatasetRangeRequest(status, -1, STOP, PROJECTION))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DatasetRangeRequest(status, START, STOP + 1, PROJECTION))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DatasetRangeRequest(status, START, STOP, List.of("not in manifest")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DatasetRangeRequest(status, START, STOP, List.of("id", "id")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DatasetRangeRequest(status, START, STOP, List.of(" ")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DatasetRangeRequest(status, START, STOP, List.of("x".repeat(257))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DatasetRangeRequest(status, START, STOP,
                IntStream.range(0, 4097).mapToObj(Integer::toString).toList()))
                .isInstanceOf(IllegalArgumentException.class);
        for (var state : List.of(DatasetVersionState.DEFINED, DatasetVersionState.PUBLISHING, DatasetVersionState.FAILED, DatasetVersionState.RETIRING, DatasetVersionState.RETIRED)) {
            assertThatThrownBy(() -> new DatasetRangeRequest(status(state, DatasetReadStrategy.MATERIALIZED,
                    Instant.now().plusSeconds(60)), START, STOP, PROJECTION))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> new DatasetRangeRequest(status(DatasetVersionState.PUBLISHED, DatasetReadStrategy.SNAPSHOT,
                Instant.now().plusSeconds(60)), START, STOP, PROJECTION))
                .isInstanceOf(IllegalArgumentException.class);
        var calls = new AtomicInteger();
        var server = server(exchange -> {
            calls.incrementAndGet();
            exchange.close();
        });
        try {
            var rest = rest(server, Duration.ofSeconds(5));
            var datasets = rest.trainingDatasets();
            var expired = new DatasetRangeRequest(status(DatasetVersionState.PUBLISHED, DatasetReadStrategy.MATERIALIZED,
                    Instant.ofEpochMilli(1)), START, STOP, PROJECTION);
            try (rest) {
                assertThatThrownBy(() -> datasets.nextPage(expired))
                        .isInstanceOf(PangrovaClientException.class)
                        .satisfies(error -> assertThat(((PangrovaClientException) error).errorCode())
                                .isEqualTo("DATASET_RETENTION_EXPIRED"));
            }
            assertThatThrownBy(() -> datasets.nextPage(request)).isInstanceOf(IllegalStateException.class);
            assertThat(calls).hasValue(0);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void rejectsMismatchedRangeEchoAndInvalidPageCountersWithoutReplay() throws Exception {
        var calls = new AtomicInteger();
        var reply = new AtomicReference<ObjectNode>();
        var server = server(exchange -> {
            read(exchange);
            calls.incrementAndGet();
            send(exchange, 200, reply.get());
        });
        var changes = List.<Consumer<ObjectNode>>of(
                page -> ((ObjectNode) page.get("range")).put("version", ID.version() + 1),
                page -> ((ObjectNode) page.get("range")).put("catalog", "another lake"),
                page -> ((ObjectNode) page.get("range")).put("schema", "another schema"),
                page -> ((ObjectNode) page.get("range")).put("name", "another name"),
                page -> ((ObjectNode) page.get("range")).put("manifestSha256", "b".repeat(64)),
                page -> ((ObjectNode) page.get("range")).put("split", "other"),
                page -> ((ObjectNode) page.get("range")).put("epoch", 1),
                page -> ((ObjectNode) page.get("range")).put("orderVersion", "another order"),
                page -> ((ObjectNode) page.get("range")).put("start", START + 1),
                page -> ((ObjectNode) page.get("range")).put("stop", STOP - 1),
                page -> ((ObjectNode) page.get("range")).putArray("columns").add("id").add("媒体"),
                page -> ((ObjectNode) page.get("range")).put("epoch", 0.0),
                page -> page.put("pageStop", START),
                page -> page.put("pageStop", STOP + 1),
                page -> page.put("pageStop", Long.toString(START + 1)),
                page -> page.put("fullObjectBytes", 0),
                page -> page.put("fullObjectBytes", DatasetPage.MAX_FULL_OBJECT_BYTES + 1),
                page -> page.put("objectCount", 0),
                page -> page.put("objectCount", DatasetPage.MAX_OBJECT_COUNT + 1),
                page -> page.put("objectCount", Long.MAX_VALUE),
                page -> page.put("objectCount", 1.0),
                page -> page.remove("objectCount"),
                page -> page.put("unexpected", "not-page-metadata"));
        try (var rest = rest(server, Duration.ofSeconds(5))) {
            var request = request();
            for (var change : changes) {
                var page = pageWire();
                change.accept(page);
                reply.set(page);
                assertThatThrownBy(() -> rest.trainingDatasets().nextPage(request))
                        .isInstanceOf(PangrovaProtocolException.class);
            }
            assertThat(calls).hasValue(changes.size());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void unavailableOrTimedOutPageIsNotSilentlyReplayed() throws Exception {
        var calls = new AtomicInteger();
        var wait = new CountDownLatch(1);
        var received = new CountDownLatch(1);
        var server = server(exchange -> {
            read(exchange);
            int call = calls.incrementAndGet();
            if (call == 1) {
                send(exchange, 503, Map.of("error_code", "UNAVAILABLE", "message", "Fixture unavailable"));
            } else {
                received.countDown();
                try {
                    wait.await(3, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                } finally {
                    exchange.close();
                }
            }
        });
        try (var rest = rest(server, Duration.ofSeconds(5));
                var shortDeadline = rest(server, Duration.ofMillis(300))) {
            var request = request();
            assertThatThrownBy(() -> rest.trainingDatasets().nextPage(request))
                    .isInstanceOf(PangrovaServerException.class).hasMessageContaining("Fixture unavailable");
            assertThatThrownBy(() -> shortDeadline.trainingDatasets().nextPage(request))
                    .isInstanceOf(PangrovaConnectionException.class)
                    .satisfies(error -> {
                        var failure = (PangrovaConnectionException) error;
                        assertThat(failure.errorCode()).isEqualTo(ClientFailureCode.REQUEST_TIMEOUT.code());
                        assertThat(failure.failureCode()).contains(ClientFailureCode.REQUEST_TIMEOUT);
                        assertThat(failure.getMessage()).contains("Dataset metadata request");
                    });
            assertThat(received.await(1, TimeUnit.SECONDS)).isTrue();
            assertThat(calls).hasValue(2);
        } finally {
            wait.countDown();
            server.stop(0);
        }
    }

    @Test
    void responseAfterObservedRetentionIsNotReturnedAsCurrentPage() throws Exception {
        var calls = new AtomicInteger();
        var expiry = Instant.now().plusSeconds(2);
        var server = server(exchange -> {
            read(exchange);
            calls.incrementAndGet();
            try {
                long remaining = Math.max(0, Duration.between(Instant.now(), expiry).toMillis());
                // Wait only for the actual known retention boundary, not for an unrelated timing condition.
                TimeUnit.MILLISECONDS.sleep(remaining + 20);
                send(exchange, 200, pageWire());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                exchange.close();
            }
        });
        try (var rest = rest(server, Duration.ofSeconds(5))) {
            var request = new DatasetRangeRequest(status(DatasetVersionState.PUBLISHED, DatasetReadStrategy.MATERIALIZED,
                    expiry), START, STOP, PROJECTION);
            assertThatThrownBy(() -> rest.trainingDatasets().nextPage(request))
                    .isInstanceOf(PangrovaClientException.class)
                    .satisfies(error -> assertThat(((PangrovaClientException) error).errorCode())
                            .isEqualTo("DATASET_RETENTION_EXPIRED"));
            assertThat(calls).hasValue(1);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void oversizedPageResponseUsesExistingBoundedExchange() throws Exception {
        var calls = new AtomicInteger();
        var server = server(exchange -> {
            read(exchange);
            calls.incrementAndGet();
            exchange.sendResponseHeaders(200, DatasetMetadataWire.MAX_RESPONSE_BYTES + 1L);
            byte[] chunk = new byte[8192];
            try (var output = exchange.getResponseBody()) {
                long remaining = DatasetMetadataWire.MAX_RESPONSE_BYTES + 1L;
                while (remaining > 0) {
                    int size = (int) Math.min(remaining, chunk.length);
                    output.write(chunk, 0, size);
                    remaining -= size;
                }
            } catch (IOException disconnected) {
                // A bounded client may cancel the oversized response before the fixture finishes.
            } finally {
                exchange.close();
            }
        });
        try (var rest = rest(server, Duration.ofSeconds(5))) {
            assertThatThrownBy(() -> rest.trainingDatasets().nextPage(request()))
                    .isInstanceOf(PangrovaProtocolException.class).hasMessageContaining("byte limit");
            assertThat(calls).hasValue(1);
        } finally {
            server.stop(0);
        }
    }

    private static DatasetRangeRequest request() {
        return new DatasetRangeRequest(status(DatasetVersionState.PUBLISHED, DatasetReadStrategy.MATERIALIZED,
                Instant.now().plusSeconds(60)), START, STOP, PROJECTION);
    }

    private static DatasetVersionStatus status(DatasetVersionState state, DatasetReadStrategy strategy, Instant expiry) {
        boolean materialized = strategy == DatasetReadStrategy.MATERIALIZED;
        return new DatasetVersionStatus(ID, state, strategy,
                materialized ? DatasetReadCapability.MATERIALIZED_RANGE : DatasetReadCapability.SNAPSHOT_SQL,
                DIGEST, DIGEST, List.of("id", "媒体"), materialized ? STOP : null,
                materialized ? DatasetVersionStatus.MATERIALIZED_ORDER_VERSION : null,
                materialized ? 0 : null, expiry.toEpochMilli(),
                materialized ? "generation" : null, materialized ? "job" : null,
                List.of(new SourceVersion("lake.raw.samples", "ICEBERG", "1")));
    }

    private static ObjectNode versionWire(long expiry) {
        var result = JsonMapperFactory.create().createObjectNode();
        result.put("catalog", ID.catalog());
        result.put("schema", ID.schema());
        result.put("name", ID.name());
        result.put("version", ID.version());
        result.put("state", "PUBLISHED");
        result.put("generation", "generation");
        result.put("manifestSha256", DIGEST);
        result.put("schemaSha256", DIGEST);
        result.putArray("columns").add("id").add("媒体");
        result.putObject("splitRowCounts").put("all", STOP);
        result.put("orderVersion", DatasetVersionStatus.MATERIALIZED_ORDER_VERSION);
        result.put("epoch", 0);
        result.put("retentionUntilEpochMs", expiry);
        result.put("jobId", "job");
        result.put("readStrategy", "MATERIALIZED");
        result.put("readCapability", "MATERIALIZED_RANGE");
        result.putArray("sourceVersions").addObject()
                .put("sourceId", "lake.raw.samples").put("format", "ICEBERG").put("snapshot", "1");
        return result;
    }

    private static ObjectNode rangeWire(long start, long stop) {
        var range = JsonMapperFactory.create().createObjectNode();
        range.put("catalog", ID.catalog());
        range.put("schema", ID.schema());
        range.put("name", ID.name());
        range.put("version", ID.version());
        range.put("manifestSha256", DIGEST);
        range.put("split", "all");
        range.put("epoch", 0);
        range.put("orderVersion", DatasetVersionStatus.MATERIALIZED_ORDER_VERSION);
        range.put("start", start);
        range.put("stop", stop);
        range.putArray("columns").add("媒体").add("id");
        return range;
    }

    private static ObjectNode pageWire() {
        var page = JsonMapperFactory.create().createObjectNode();
        page.set("range", rangeWire(START, STOP));
        page.put("pageStop", START + 3);
        page.put("fullObjectBytes", 4096L);
        page.put("objectCount", 1);
        return page;
    }

    private static HttpServer server(HttpHandler handler) throws IOException {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(PATH, handler);
        server.start();
        return server;
    }

    private static PangrovaRestClient rest(HttpServer server, Duration timeout) {
        return PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                .coordinatorPort(server.getAddress().getPort()).requestTimeout(timeout).build();
    }

    private static JsonNode read(HttpExchange exchange) throws IOException {
        return JsonMapperFactory.reader().readTree(exchange.getRequestBody());
    }

    private static void send(HttpExchange exchange, int status, Object payload) throws IOException {
        byte[] bytes = JsonMapperFactory.writer().writeValueAsBytes(payload);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }
}

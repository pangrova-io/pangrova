package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;
import io.openlineage.client.transports.HttpConfig;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.governance.api.enums.ColumnDerivationKind;
import org.pangrova.governance.api.enums.LineageEventType;
import org.pangrova.governance.lineage.openlineage.OpenLineageHttpTransport;
import org.pangrova.governance.runtime.lineage.LineageAcceptance;
import org.pangrova.governance.runtime.lineage.LineageEventEmitter;
import org.pangrova.query.api.lineage.QueryLineageFact;
import org.pangrova.query.api.lineage.QueryLineageMetadata;

import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Exercise actual SDK delivery, rejection and successor ownership on the selected MetaServer. */
public final class LiveLineageDelivery {
    private static final String NS = "query-host-lineage";
    private final CoordinatorMetaRuntime runtime;
    private final List<JsonNode> received = new CopyOnWriteArrayList<>();
    private final CountDownLatch rejected = new CountDownLatch(1);
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch unblock = new CountDownLatch(1);
    private final HttpServer receiver;

    private LiveLineageDelivery(CoordinatorMetaRuntime runtime) throws Exception {
        this.runtime = runtime;
        receiver = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        receiver.createContext("/", exchange -> {
            try (exchange) {
                var event = JsonMapperFactory.shared().readTree(exchange.getRequestBody());
                var path = exchange.getRequestURI().getPath();
                if (path.equals("/hold")) {
                    entered.countDown();
                    try {
                        if (!unblock.await(8, TimeUnit.SECONDS)) throw new java.io.IOException("POST not released");
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new java.io.IOException("POST interrupted", interrupted);
                    }
                    exchange.sendResponseHeaders(503, -1);
                } else if (path.equals("/reject")) {
                    exchange.sendResponseHeaders(503, -1);
                    rejected.countDown();
                } else {
                    received.add(event);
                    exchange.sendResponseHeaders(202, -1);
                }
            }
        });
    }

    public static void verify(CoordinatorBootstrap host, boolean failures, int pages, int pairs) throws Exception {
        var test = new LiveLineageDelivery(host.metaRuntime());
        test.receiver.start();
        try {
            if (failures) {
                test.recover();
                test.lostAcknowledgement();
                test.stopWhileInFlight();
            }
            test.backlog(pages, pairs);
        } finally {
            test.receiver.stop(0);
        }
    }

    private void recover() throws Exception {
        var queue = new MetaLineageOutbox(runtime, NS);
        assertThat(queue.pendingCount()).isZero();
        var id = UUID.randomUUID().toString();
        var start = fact(id, LineageEventType.START, 1000);
        var fail = fact(id, LineageEventType.FAIL, 1001);
        assertThatThrownBy(() -> queue.append(fail)).isInstanceOf(IllegalStateException.class);
        assertThat(queue.pendingCount()).isZero();
        queue.append(start);
        queue.append(fail);
        queue.append(start);
        assertThatThrownBy(() -> queue.append(fact(id, LineageEventType.START, 1002)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> queue.claim("other", Duration.ofSeconds(2)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(queue.pendingCount()).isEqualTo(2);
        var expired = queue.claim(NS, Duration.ofMillis(250)).orElseThrow();
        assertThat(expired.fact()).isEqualTo(start);
        var next = await().atMost(Duration.ofSeconds(5)).until(() -> queue.claim(NS, Duration.ofSeconds(5)),
                Optional::isPresent).orElseThrow();
        assertThat(next.fact()).isEqualTo(start);
        assertThat(next.token()).isGreaterThan(expired.token());
        assertThatThrownBy(() -> queue.acknowledge(expired)).isInstanceOf(IllegalStateException.class);
        queue.release(next);
        try (var owner = new LineageEventEmitter(transport("/reject"), queue, NS)) {
            assertThat(rejected.await(10, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(queue.pendingCount()).isEqualTo(2);
        assertThat(received).isEmpty();
        drain();
        assertThat(received).extracting(event -> event.path("eventType").asText()).containsExactly("START", "FAIL");
        assertThat(Instant.parse(received.get(0).path("eventTime").asText()).toEpochMilli()).isEqualTo(1000);
        assertThat(received.get(0).at("/run/facets/pangrova_delivery/eventId").asText())
                .isEqualTo(start.eventId().toString());
        assertThat(received.get(1).at("/run/facets/pangrova_delivery/eventId").asText())
                .isEqualTo(fail.eventId().toString());
        assertThat(received.get(1).at("/run/facets/errorMessage/message").asText())
                .isEqualTo("actual query failure");
        assertThat(received.get(1).at("/outputs/0/facets/columnLineage/fields/total/inputFields/0/field")
                .asText()).isEqualTo("amount");
        queue.append(start);
        queue.append(fail);
        assertThat(queue.pendingCount()).isZero();
        System.out.println("PASS Meta lineage replay, expiry, stale ACK, HTTP rejection and ordered recovery");
    }

    private void lostAcknowledgement() throws Exception {
        received.clear();
        var queue = new MetaLineageOutbox(runtime, NS);
        var id = UUID.randomUUID().toString();
        var start = fact(id, LineageEventType.START, 2000);
        var fail = fact(id, LineageEventType.FAIL, 2001);
        queue.append(start);
        queue.append(fail);
        var first = queue.claim(NS, Duration.ofSeconds(1)).orElseThrow();
        assertThat(first.fact()).isEqualTo(start);
        try (var transport = transport("/accept")) {
            LineageAcceptance.deliver(transport, first.fact());
        }
        assertThat(received).hasSize(1);
        assertThat(queue.pendingCount()).isEqualTo(2);
        drain();
        assertThat(received).extracting(event -> event.path("eventType").asText())
                .containsExactly("START", "START", "FAIL");
        assertThat(received).extracting(event -> event.at("/run/facets/pangrova_delivery/eventId").asText())
                .containsExactly(start.eventId().toString(), start.eventId().toString(), fail.eventId().toString());
        assertThatThrownBy(() -> queue.acknowledge(first)).isInstanceOf(IllegalStateException.class);
        System.out.println("PASS accepted HTTP without local ACK replays frozen identity before terminal");
    }

    private void stopWhileInFlight() throws Exception {
        received.clear();
        var queue = new MetaLineageOutbox(runtime, NS);
        var id = UUID.randomUUID().toString();
        var start = fact(id, LineageEventType.START, 3000);
        queue.append(start);
        queue.append(fact(id, LineageEventType.ABORT, 3001));
        var emitter = new LineageEventEmitter(transport("/hold"), queue, NS, 100);
        try {
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            emitter.close();
            assertThat(emitter.shutdownTimedOut()).isTrue();
            assertThatThrownBy(emitter::closeAndJoin).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("has not actually terminated");
            assertThatThrownBy(() -> emitter.record(start)).isInstanceOf(IllegalStateException.class);
            assertThat(queue.pendingCount()).isEqualTo(2);
        } finally {
            unblock.countDown();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                emitter.close();
                assertThat(emitter.shutdownTimedOut()).isFalse();
            });
            emitter.closeAndJoin();
        }
        assertThat(queue.pendingCount()).isEqualTo(2);
        drain();
        assertThat(received).extracting(event -> event.path("eventType").asText()).containsExactly("START", "ABORT");
        assertThat(Instant.parse(received.get(0).path("eventTime").asText()).toEpochMilli()).isEqualTo(3000);
        System.out.println("PASS in-flight HTTP retains closed producer and physical owner until join");
    }

    private void backlog(int pages, int pairs) throws Exception {
        var queue = new MetaLineageOutbox(runtime, NS);
        long original = System.currentTimeMillis() - Duration.ofMinutes(2).toMillis();
        var ids = new java.util.LinkedHashSet<String>();
        long elapsed = 0;
        for (int page = 0; page < pages; page++) {
            received.clear();
            var batch = new java.util.ArrayList<String>();
            for (int i = 0; i < pairs; ++i) {
                var id = UUID.randomUUID().toString();
                assertThat(ids.add(id)).isTrue();
                batch.add(id);
                queue.append(fact(id, LineageEventType.START, original));
                queue.append(fact(id, LineageEventType.COMPLETE, original + 1));
            }
            assertThat(queue.pendingCount()).isEqualTo(2L * pairs);
            long began = System.nanoTime();
            drain();
            elapsed += Duration.ofNanos(System.nanoTime() - began).toMillis();
            assertThat(received).hasSize(2 * pairs);
            for (String id : batch) {
                assertThat(received).filteredOn(event -> id.equals(event.at("/run/runId").asText()))
                        .extracting(event -> event.path("eventType").asText()).containsExactly("START", "COMPLETE");
            }
        }
        assertThat(ids).hasSize(pages * pairs);
        var oldest = ids.iterator().next();
        queue.append(fact(oldest, LineageEventType.START, original));
        queue.append(fact(oldest, LineageEventType.COMPLETE, original + 1));
        assertThat(queue.pendingCount()).isZero();
        System.out.println("PASS successor ordered pairs=" + ids.size() + " pending=0 drainMillis=" + elapsed);
    }

    private void drain() throws Exception {
        var queue = new MetaLineageOutbox(runtime, NS);
        try (var successor = new LineageEventEmitter(transport("/accept"), queue, NS)) {
            await().atMost(Duration.ofSeconds(45)).untilAsserted(() -> assertThat(queue.pendingCount()).isZero());
        }
    }

    private OpenLineageHttpTransport transport(String path) {
        var config = new HttpConfig();
        config.setUrl(URI.create("http://127.0.0.1:" + receiver.getAddress().getPort()));
        config.setEndpoint(path);
        config.setTimeoutInMillis(5000);
        return new OpenLineageHttpTransport(config, NS);
    }

    private static QueryLineageFact fact(String id, LineageEventType phase, long timestamp) {
        var source = new QueryLineageMetadata.SourceColumn(NS, "source.orders", "amount");
        var column = new QueryLineageMetadata.Column("total", List.of(source), ColumnDerivationKind.AGGREGATE);
        var metadata = new QueryLineageMetadata(
                List.of(new QueryLineageMetadata.Dataset(NS, "source.orders", List.of(), null)),
                List.of(new QueryLineageMetadata.Dataset(NS, "target.totals", List.of(column), null)));
        return new QueryLineageFact(NS, id, phase, timestamp,
                phase == LineageEventType.START ? "INSERT INTO target.totals SELECT SUM(amount) FROM source.orders" : null,
                phase == LineageEventType.FAIL ? "actual query failure" : null, metadata);
    }
}

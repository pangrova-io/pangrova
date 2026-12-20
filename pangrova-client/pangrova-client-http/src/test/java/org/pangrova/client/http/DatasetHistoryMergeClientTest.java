package org.pangrova.client.http;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetHistoryMergeClientTest {
    private static final String ID = "a18ee6ef-b74f-4ebb-996a-d7454db5d7ab";
    private static final String MANIFEST = "d".repeat(64);
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final String PATH = "/v1/training-datasets/lake%20data/events/frozen/versions/17"
            + "/retained-history/merge-base";

    @Test
    void authorizedMergeIsExplicitAndNeverReplayed(@TempDir Path directory) throws Exception {
        var requests = new CopyOnWriteArrayList<String>();
        var bodies = new CopyOnWriteArrayList<JsonNode>();
        var statuses = new AtomicInteger(200);
        var submissions = new CopyOnWriteArrayList<String>();
        try (var authority = new TestTlsAuthority(directory)) {
            var identity = authority.issue("history-merge", "localhost", false);
            var store = directory.resolve("history.jks");
            TestHttpsEndpoint.writeTrustStore(store, authority.root(), "fixture-password".toCharArray());
            var server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(authority.root(), identity)));
            server.createContext("/v1/training-datasets", exchange -> {
                requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI().getRawPath() + " "
                        + exchange.getRequestHeaders().getFirst("Authorization"));
                bodies.add(JsonMapperFactory.reader().readTree(exchange.getRequestBody()));
                byte[] bytes = JsonMapperFactory.writer().writeValueAsBytes(
                        Map.of("executionId", ID, "baseVersion", 2, "publishedVersion", 3, "rows", 10_000));
                if (exchange.getRequestHeaders().getFirst("Prefer") != null) {
                    var key = exchange.getRequestHeaders().getFirst("Idempotency-Key");
                    submissions.add(exchange.getRequestHeaders().getFirst("Prefer") + " " + key);
                    if (!"absent".equals(key)) exchange.getResponseHeaders().set("Preference-Applied", "respond-async");
                    var owner = new org.pangrova.common.client.query.QueryOwnerEndpoint(
                            "coord", "incarnation", "localhost", 8443, "unsigned".equals(key) ? null : "ticket");
                    bytes = JsonMapperFactory.writer().writeValueAsBytes(
                            new org.pangrova.common.client.query.SubmitQueryResponse(ID, "QUEUED",
                                    org.pangrova.common.enums.ResultDisposition.PENDING, null, List.of(), owner));
                }
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(statuses.get(), bytes.length);
                exchange.getResponseBody().write(bytes);
                exchange.close();
            });
            server.start();
            try (var rest = PangrovaRestClient.builder().coordinatorHost("localhost")
                    .coordinatorPort(server.getAddress().getPort()).useTls(true).trustStorePath(store.toString())
                    .trustStorePassword("fixture-password").bearerToken("fixture-history")
                    .retryPolicy(new RetryPolicy(3, Duration.ZERO, Duration.ZERO, 1.0)).build()) {
                var datasets = rest.trainingDatasets();
                assertThatThrownBy(() -> datasets.mergeRetainedHistoryBase(history(1), TIMEOUT))
                        .isInstanceOf(PangrovaClientException.class);
                assertThat(requests).isEmpty();
                var history = history(Instant.now().plusSeconds(60).toEpochMilli());
                var merged = new DatasetClient.RetainedHistory(history.id(), MANIFEST, history.columns(),
                        history.outputSchemaSha256(), history.retentionUntilEpochMs(), 3);
                assertThatThrownBy(() -> datasets.mergeRetainedHistoryBase(merged, TIMEOUT))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThat(requests).isEmpty();
                assertThat(datasets.mergeRetainedHistoryBase(history, TIMEOUT))
                        .isEqualTo(new DatasetClient.HistoryBaseMerge(ID, 2, 3, 10_000));
                statuses.set(202);
                assertThatThrownBy(() -> datasets.submitRetainedHistoryBaseMerge(history, "wrong,key", TIMEOUT))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> datasets.submitRetainedHistoryBaseMerge(merged, "merge-1", TIMEOUT))
                        .isInstanceOf(IllegalArgumentException.class);
                var admission = datasets.submitRetainedHistoryBaseMerge(history, "merge-1", TIMEOUT);
                assertThat(admission.queryId()).isEqualTo(ID);
                assertThat(admission.ownerEndpoint().routeTicket()).isEqualTo("ticket");
                for (String key : List.of("absent", "unsigned")) {
                    assertThatThrownBy(() -> datasets.submitRetainedHistoryBaseMerge(history, key, TIMEOUT))
                            .isInstanceOf(PangrovaClientException.class);
                }
                for (int status : List.of(201, 503)) {
                    statuses.set(status);
                    assertThatThrownBy(() -> datasets.submitRetainedHistoryBaseMerge(history, "merge-1", TIMEOUT))
                            .isInstanceOf(PangrovaClientException.class);
                    assertThatThrownBy(() -> datasets.mergeRetainedHistoryBase(history, TIMEOUT))
                            .isInstanceOf(PangrovaClientException.class);
                }
            } finally {
                server.stop(0);
            }
        }
        assertThat(submissions).containsExactly("respond-async merge-1", "respond-async absent",
                "respond-async unsigned", "respond-async merge-1", "respond-async merge-1");
        assertThat(requests).hasSize(8).containsOnly("POST " + PATH + " Bearer fixture-history");
        assertThat(bodies).hasSize(8).containsOnly(JsonMapperFactory.shared().createObjectNode()
                .put("manifestSha256", MANIFEST));
    }

    @Test
    void asynchronousAcceptanceRequiresTheExactSignedPendingReceipt() throws Exception {
        var mapper = JsonMapperFactory.create();
        var valid = mapper.createObjectNode().put("query_id", ID).put("state", "QUEUED")
                .put("result_disposition", "PENDING");
        valid.putArray("column_names");
        var owner = valid.putObject("owner_endpoint").put("coordinator_id", "owner")
                .put("incarnation", "instance").put("host", "localhost").put("port", 8443)
                .put("route_ticket", "test-route");
        assertThat(DatasetHistoryWire.submission(mapper.writeValueAsBytes(valid)).queryId()).isEqualTo(ID);
        for (var invalid : List.of(valid.deepCopy().put("query_id", ID.toUpperCase(java.util.Locale.ROOT)),
                valid.deepCopy().put("unexpected", "test"), valid.deepCopy().putNull("column_names"),
                valid.deepCopy().set("owner_endpoint", owner.deepCopy().put("route_ticket", "a".repeat(4097))),
                valid.deepCopy().set("owner_endpoint", owner.deepCopy().put("incarnation", 1)),
                valid.deepCopy().set("owner_endpoint", owner.deepCopy().put("port", "8443")))) {
            assertThatThrownBy(() -> DatasetHistoryWire.submission(mapper.writeValueAsBytes(invalid)))
                    .isInstanceOf(PangrovaProtocolException.class).hasMessageNotContaining("test-route");
        }
    }

    @Test
    void malformedReceiptCannotConfirmAMerge() throws Exception {
        var mapper = JsonMapperFactory.create();
        var valid = mapper.createObjectNode().put("executionId", ID).put("baseVersion", 2)
                .put("publishedVersion", 3).put("rows", 1);
        assertThat(DatasetHistoryWire.merge(mapper.writeValueAsBytes(valid)).rows()).isOne();
        for (var invalid : List.of(valid.deepCopy().put("rows", 0), valid.deepCopy().put("rows", 10_001),
                valid.deepCopy().put("rows", true), valid.deepCopy().put("rows", 1.0),
                valid.deepCopy().put("executionId", "invalid"), valid.deepCopy().put("executionId", ID.toUpperCase()),
                valid.deepCopy().put("baseVersion", 1), valid.deepCopy().put("baseVersion", 3),
                valid.deepCopy().put("publishedVersion", 4),
                valid.deepCopy().put("unexpected", "value"), valid.deepCopy().without("baseVersion"))) {
            assertThatThrownBy(() -> DatasetHistoryWire.merge(mapper.writeValueAsBytes(invalid)))
                    .isInstanceOf(PangrovaProtocolException.class);
        }
    }

    private static DatasetClient.RetainedHistory history(long expiry) {
        return new DatasetClient.RetainedHistory(new DatasetVersionId("lake data", "events", "frozen", 17),
                MANIFEST, List.of("event_id"), "b".repeat(64), expiry, 2);
    }
}

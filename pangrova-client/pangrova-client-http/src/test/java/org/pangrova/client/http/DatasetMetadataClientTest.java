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
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.dataset.DatasetVersionStatus;
import org.pangrova.common.enums.DatasetReadCapability;
import org.pangrova.common.enums.DatasetReadStrategy;
import org.pangrova.common.client.dataset.DatasetVersionStatus.SourceVersion;
import org.pangrova.common.enums.DatasetVersionState;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.nio.channels.Channels;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetMetadataClientTest {
    private static final DatasetVersionId ID = new DatasetVersionId("lake data", "training", "samples", 9_007_199_254_740_993L);
    private static final String PATH = "/v1/training-datasets/lake%20data/training/samples/versions/" + ID.version();
    private static final String DIGEST = "a".repeat(64);
    private static final String TOKEN = "fixture-dataset-token";

    @TempDir
    Path directory;

    @Test
    void exactSnapshotMetadataThroughAuthenticatedTlsHasNoReadLease() throws Exception {
        var received = new CopyOnWriteArrayList<Request>();
        try (var authority = new TestTlsAuthority(directory)) {
            var identity = authority.issue("dataset-rest", "localhost", false);
            var store = directory.resolve("dataset-rest.jks");
            TestHttpsEndpoint.writeTrustStore(store, authority.root(), "fixture-password".toCharArray());
            var server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(authority.root(), identity)));
            server.createContext("/v1/training-datasets", exchange -> {
                received.add(capture(exchange));
                send(exchange, 200, snapshot("PUBLISHED"));
            });
            server.start();
            try (var rest = PangrovaRestClient.builder().coordinatorHost("localhost")
                    .coordinatorPort(server.getAddress().getPort()).useTls(true).trustStorePath(store.toString())
                    .trustStorePassword("fixture-password").bearerToken(TOKEN).build()) {
                var status = rest.trainingDatasets().versionStatus(ID);
                assertThat(status.id()).isEqualTo(ID);
                assertThat(status.state()).isEqualTo(DatasetVersionState.PUBLISHED);
                assertThat(status.readStrategy()).isEqualTo(DatasetReadStrategy.SNAPSHOT);
                assertThat(status.readCapability()).isEqualTo(DatasetReadCapability.SNAPSHOT_SQL);
                assertThat(status.manifestSha256()).isEqualTo(DIGEST);
                assertThat(status.rowCount()).isNull();
                assertThat(status.retentionUntil()).isEqualTo(Instant.ofEpochMilli(1));
                assertThat(status.sourceVersions()).containsExactly(
                        new SourceVersion("lake.raw.a", "ICEBERG", "9007199254740993"),
                        new SourceVersion("lance.db.records", "LANCE", "1"));
                assertThatThrownBy(() -> status.columns().add("mutated")).isInstanceOf(UnsupportedOperationException.class);
                assertThatThrownBy(() -> status.sourceVersions().clear()).isInstanceOf(UnsupportedOperationException.class);
            } finally {
                server.stop(0);
            }
        }
        assertThat(received).containsExactly(new Request("GET", PATH, "Bearer " + TOKEN, 0));
    }

    @Test
    void reopensPublishedEmptySchemaOverAuthenticatedTlsWithoutAnyDataRequest() throws Exception {
        var version = emptyResult();
        var schema = new Schema(List.of(Field.notNullable("id", new ArrowType.Int(64, true)),
                new Field("媒体", new FieldType(true, ArrowType.Struct.INSTANCE, null, Map.of("unit", "µs")),
                        List.of(Field.nullable("url", ArrowType.Utf8.INSTANCE)))), Map.of("origin", "result"));
        byte[] bytes = writeSchema(schema);
        var proof = schemaEvidence(bytes);
        var received = new CopyOnWriteArrayList<Request>();
        var queries = new CopyOnWriteArrayList<String>();
        try (var authority = new TestTlsAuthority(directory)) {
            var identity = authority.issue("dataset-empty", "localhost", false);
            var store = directory.resolve("dataset-empty.jks");
            TestHttpsEndpoint.writeTrustStore(store, authority.root(), "fixture-password".toCharArray());
            var server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(authority.root(), identity)));
            server.createContext("/v1/training-datasets", exchange -> {
                received.add(capture(exchange));
                String query = exchange.getRequestURI().getRawQuery();
                queries.add(query == null ? "" : query);
                var response = new HashMap<>(version);
                if ("includeArrowSchema=true".equals(query)) response.put("arrowSchema", proof);
                send(exchange, 200, response);
            });
            server.start();
            try (var rest = PangrovaRestClient.builder().coordinatorHost("localhost")
                    .coordinatorPort(server.getAddress().getPort()).useTls(true).trustStorePath(store.toString())
                    .trustStorePassword("fixture-password").bearerToken(TOKEN).build()) {
                var datasets = rest.trainingDatasets();
                var status = datasets.versionStatus(ID);
                assertThat(datasets.emptyArrowSchemaStream(status)).containsExactly(bytes);
            } finally {
                server.stop(0);
            }
        }
        var get = new Request("GET", PATH, "Bearer " + TOKEN, 0);
        assertThat(received).containsExactly(get, get);
        assertThat(queries).containsExactly("", "includeArrowSchema=true");
    }

    @Test
    void differentVersionOrPhysicalSchemaNeverReopensTheExpectedEmptyResult() throws Exception {
        var reply = new AtomicReference<Map<String, Object>>(emptyResult());
        var requests = new AtomicInteger();
        var server = server(exchange -> {
            requests.incrementAndGet();
            send(exchange, 200, reply.get());
        });
        var bytes = writeSchema(new Schema(List.of(Field.nullable("id", ArrowType.Utf8.INSTANCE),
                Field.nullable("媒体", ArrowType.Utf8.INSTANCE))));
        var other = writeSchema(new Schema(List.of(Field.nullable("different", ArrowType.Utf8.INSTANCE))));
        var changes = List.<Consumer<Map<String, Object>>>of(
                v -> v.put("arrowSchema", schemaEvidence(other)),
                v -> v.put("arrowSchema", schemaEvidence(new byte[24])),
                v -> {
                    var bad = new HashMap<>(schemaEvidence(bytes));
                    bad.put("ipcSha256", "b".repeat(64));
                    v.put("arrowSchema", bad);
                },
                v -> {
                    var bad = new HashMap<>(schemaEvidence(bytes));
                    bad.put("logicalSchemaSha256", "c".repeat(64));
                    v.put("arrowSchema", bad);
                },
                v -> v.put("manifestSha256", "b".repeat(64)),
                v -> v.put("state", "RETIRED"),
                v -> v.remove("arrowSchema"));
        try (var rest = rest(server)) {
            var datasets = rest.trainingDatasets();
            var status = datasets.versionStatus(ID);
            for (var change : changes) {
                var value = emptyResult();
                value.put("arrowSchema", schemaEvidence(bytes));
                change.accept(value);
                reply.set(value);
                assertThatThrownBy(() -> datasets.emptyArrowSchemaStream(status))
                        .isInstanceOf(PangrovaProtocolException.class);
            }
            var nonempty = emptyResult();
            nonempty.put("splitRowCounts", Map.of("all", 1));
            reply.set(nonempty);
            var rows = datasets.versionStatus(ID);
            assertThatThrownBy(() -> datasets.emptyArrowSchemaStream(rows)).isInstanceOf(IllegalArgumentException.class);
            assertThat(requests).hasValue(2 + changes.size());
        } finally {
            server.stop(0);
        }
    }

    private static Map<String, Object> emptyResult() {
        var result = materialized("PUBLISHED");
        result.put("manifestSha256", DIGEST);
        result.put("generation", "generation-1");
        result.put("jobId", "job-1");
        result.put("splitRowCounts", Map.of("all", 0));
        result.put("retentionUntilEpochMs", 4_102_444_800_000L);
        return result;
    }

    private static Map<String, Object> schemaEvidence(byte[] bytes) {
        return Map.of("format", "ARROW_IPC_SCHEMA_STREAM_V1", "ipcBase64", Base64.getEncoder().encodeToString(bytes),
                "ipcSha256", Sha256Digests.sha256Hex(bytes), "logicalSchemaSha256", DIGEST);
    }

    private static byte[] writeSchema(Schema schema) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var channel = new WriteChannel(Channels.newChannel(bytes))) {
            MessageSerializer.serialize(channel, schema);
            ArrowStreamWriter.writeEndOfStream(channel, IpcOption.DEFAULT);
        }
        return bytes.toByteArray();
    }

    @Test
    void observesPendingAndRetiredMaterializedVersionsWithoutInventingRows() throws Exception {
        var reply = new AtomicReference<Map<String, Object>>(materialized("PUBLISHING"));
        var server = server(exchange -> send(exchange, 200, reply.get()));
        try (var rest = rest(server)) {
            var datasets = rest.trainingDatasets();
            var pending = datasets.versionStatus(ID);
            assertThat(pending.state()).isEqualTo(DatasetVersionState.PUBLISHING);
            assertThat(pending.readStrategy()).isEqualTo(DatasetReadStrategy.MATERIALIZED);
            assertThat(pending.sourceVersions()).extracting(SourceVersion::sourceId)
                    .containsExactly("lake.raw.a", "lance.db.records");
            assertThat(pending.physicalRead()).isNull();
            assertThat(pending.manifestSha256()).isNull();
            assertThat(pending.rowCount()).isNull();
            var published = materialized("PUBLISHED");
            published.put("manifestSha256", DIGEST);
            published.put("generation", "generation-1");
            published.put("jobId", "job-1");
            published.put("splitRowCounts", Map.of("all", 0L));
            reply.set(published);
            assertThat(datasets.versionStatus(ID).rowCount()).isZero();
            published.put("splitRowCounts", Map.of("all", 9_007_199_254_740_993L));
            reply.set(published);
            var exact = datasets.versionStatus(ID);
            assertThat(exact.rowCount()).isEqualTo(9_007_199_254_740_993L);
            assertThat(exact.sourceVersions()).isEqualTo(pending.sourceVersions());
            published.put("state", "RETIRED");
            reply.set(published);
            assertThat(datasets.versionStatus(ID).state()).isEqualTo(DatasetVersionState.RETIRED);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void rejectsMalformedOrContradictoryCurrentVersionMetadata() throws Exception {
        var reply = new AtomicReference<Map<String, Object>>();
        var calls = new AtomicInteger();
        var server = server(exchange -> {
            calls.incrementAndGet();
            send(exchange, 200, reply.get());
        });
        var changes = List.<Consumer<Map<String, Object>>>of(
                metadata -> metadata.put("version", ID.version() + 1),
                metadata -> metadata.put("version", "9007199254740993"),
                metadata -> metadata.put("state", "UNKNOWN"),
                metadata -> metadata.put("readCapability", "MATERIALIZED_RANGE"),
                metadata -> metadata.put("manifestSha256", null),
                metadata -> metadata.put("schemaSha256", "not-a-digest"),
                metadata -> metadata.put("columns", List.of("id", "id")),
                metadata -> metadata.put("splitRowCounts", Map.of("all", 5)),
                metadata -> metadata.remove("sourceVersions"),
                metadata -> metadata.put("sourceVersions", List.of()),
                metadata -> metadata.put("sourceVersions", IntStream.range(0, 17)
                        .mapToObj(i -> source(String.format("lake.raw.s%02d", i))).toList()),
                metadata -> metadata.put("sourceVersions", List.of(source("lance.db.records"), source("lake.raw.a"))),
                metadata -> metadata.put("sourceVersions", List.of(source("lake.raw.a"), source("lake.raw.a"))),
                metadata -> metadata.put("sourceVersions", List.of(Map.of("sourceId", "lake.raw.a", "format",
                        "ICEBERG", "snapshot", "1", "extra", "not-metadata"))),
                metadata -> metadata.put("retentionUntilEpochMs", Long.MAX_VALUE),
                metadata -> metadata.put("unexpected", "not-current-contract"));
        try (var rest = rest(server)) {
            for (var change : changes) {
                var invalid = snapshot("PUBLISHED");
                change.accept(invalid);
                reply.set(invalid);
                assertThatThrownBy(() -> rest.trainingDatasets().versionStatus(ID))
                        .isInstanceOf(PangrovaProtocolException.class)
                        .hasMessageContaining("requested version contract");
            }
            assertThat(calls).hasValue(changes.size());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void canonicalUtf8SourceOrderAndStrictJsonArePreserved() throws Exception {
        var selected = snapshot("PUBLISHED");
        selected.put("sourceVersions", List.of(source("lake.raw.\uE000"), source("lake.raw.\uD800\uDC00")));
        var json = JsonMapperFactory.writer().writeValueAsString(selected);
        var replies = new AtomicReference<>(json.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var server = server(exchange -> sendBytes(exchange, 200, replies.get()));
        try (var rest = rest(server)) {
            assertThat(rest.trainingDatasets().versionStatus(ID).sourceVersions())
                    .extracting(SourceVersion::sourceId)
                    .containsExactly("lake.raw.\uE000", "lake.raw.\uD800\uDC00");
            replies.set((json + " {}").getBytes(java.nio.charset.StandardCharsets.UTF_8));
            assertThatThrownBy(() -> rest.trainingDatasets().versionStatus(ID))
                    .isInstanceOf(PangrovaProtocolException.class);
            replies.set((json.substring(0, json.length() - 1) + ",\"state\":\"PUBLISHED\"}")
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8));
            assertThatThrownBy(() -> rest.trainingDatasets().versionStatus(ID))
                    .isInstanceOf(PangrovaProtocolException.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void metadataRequestDeadlineIsBoundedAndNeverReplayed() throws Exception {
        var calls = new AtomicInteger();
        var received = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var server = server(exchange -> {
            calls.incrementAndGet();
            received.countDown();
            try {
                release.await(3, TimeUnit.SECONDS);
                send(exchange, 200, snapshot("PUBLISHED"));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                exchange.close();
            } catch (IOException disconnected) {
                exchange.close();
            }
        });
        try (var rest = PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                .coordinatorPort(server.getAddress().getPort()).requestTimeout(Duration.ofMillis(300)).build()) {
            assertThatThrownBy(() -> rest.trainingDatasets().versionStatus(ID))
                    .isInstanceOf(PangrovaConnectionException.class)
                    .satisfies(error -> {
                        var failure = (PangrovaConnectionException) error;
                        assertThat(failure.errorCode()).isEqualTo(ClientFailureCode.REQUEST_TIMEOUT.code());
                        assertThat(failure.failureCode()).contains(ClientFailureCode.REQUEST_TIMEOUT);
                        assertThat(failure.getMessage()).contains("Dataset metadata request");
                    });
            assertThat(received.await(1, TimeUnit.SECONDS)).isTrue();
            assertThat(calls).hasValue(1);
        } finally {
            release.countDown();
            server.stop(0);
        }
    }

    @Test
    void exactErrorResponsesAreNotRetriedAndMalformedErrorsDoNotEchoBodies() throws Exception {
        var status = new AtomicInteger(403);
        var calls = new AtomicInteger();
        var reply = new AtomicReference<byte[]>(JsonMapperFactory.writer().writeValueAsBytes(
                Map.of("error_code", "AUTHORIZATION_DENIED", "message", "Dataset observation denied")));
        var server = server(exchange -> {
            calls.incrementAndGet();
            sendBytes(exchange, status.get(), reply.get());
        });
        try (var rest = rest(server)) {
            var datasets = rest.trainingDatasets();
            assertThatThrownBy(() -> datasets.versionStatus(ID))
                    .isInstanceOf(PangrovaClientException.class).hasMessageContaining("Dataset observation denied");
            status.set(503);
            reply.set(JsonMapperFactory.writer().writeValueAsBytes(
                    Map.of("error_code", "UNAVAILABLE", "message", "Fixture temporarily unavailable")));
            assertThatThrownBy(() -> datasets.versionStatus(ID))
                    .isInstanceOf(PangrovaServerException.class).hasMessageContaining("Fixture temporarily unavailable");
            reply.set("malformed fixture detail".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            assertThatThrownBy(() -> datasets.versionStatus(ID))
                    .isInstanceOf(PangrovaServerException.class)
                    .hasMessageNotContaining("malformed fixture detail").hasNoCause();
            assertThat(calls).hasValue(3);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void boundedMetadataBodyRejectsOversizeWithoutRetry() throws Exception {
        var calls = new AtomicInteger();
        var server = server(exchange -> {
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
                // An oversized response is cancelled by the bounded client.
            } finally {
                exchange.close();
            }
        });
        try (var rest = rest(server)) {
            assertThatThrownBy(() -> rest.trainingDatasets().versionStatus(ID))
                    .isInstanceOf(PangrovaProtocolException.class).hasMessageContaining("byte limit")
                    // The body arrived intact and was simply larger than the admitted bound, so the client
                    // reports its own budget rather than accusing the Coordinator of a contract defect.
                    .satisfies(error -> assertThat(((PangrovaProtocolException) error).errorCode())
                            .isEqualTo("CONTROL_RESPONSE_LIMIT_EXCEEDED"));
            assertThat(calls).hasValue(1);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void exactIdentityValidationAndClosedOwnerIssueNoRequests() throws Exception {
        assertThatThrownBy(() -> new DatasetVersionId("lake", "raw", "samples", 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DatasetVersionId("lake", "", "samples", 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(new DatasetVersionId("lake", "raw", "样本", 1).name()).isEqualTo("样本");
        var calls = new AtomicInteger();
        var server = server(exchange -> {
            calls.incrementAndGet();
            send(exchange, 200, snapshot("PUBLISHED"));
        });
        try {
            var rest = rest(server);
            var datasets = rest.trainingDatasets();
            rest.close();
            assertThatThrownBy(() -> datasets.versionStatus(ID)).isInstanceOf(IllegalStateException.class);
            assertThat(calls).hasValue(0);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void optionalPublicPhysicalReadPreservesTheOriginalSnapshotCapability() throws Exception {
        var body = snapshot("PUBLISHED");
        body.put("sourceVersions", List.of(
                Map.of("sourceId", "lake.raw.a", "format", "PAIMON", "snapshot", "4"),
                Map.of("sourceId", "media.raw.b", "format", "LANCE", "snapshot", "7")));
        var physical = new java.util.HashMap<String, Object>();
        physical.put("contractVersion", "source-occurrence-locator-v1");
        physical.put("planSha256", null);
        physical.put("maxPageRows", 64);
        body.put("physicalRead", physical);
        var status = DatasetMetadataWire.version(
                org.pangrova.common.json.JsonMapperFactory.shared().writeValueAsBytes(body), ID);
        assertThat(status.readCapability()).isEqualTo(DatasetReadCapability.SNAPSHOT_SQL);
        assertThat(status.physicalRead().planSha256()).isNull();
        physical.put("planSha256", DIGEST);
        var sealed = DatasetMetadataWire.version(
                org.pangrova.common.json.JsonMapperFactory.shared().writeValueAsBytes(body), ID);
        assertThat(sealed.physicalRead().planSha256()).isEqualTo(DIGEST);
    }

    @Test
    void publishedSingletonRetainsItsPhysicalReadDescriptor() throws Exception {
        var body = snapshot("PUBLISHED");
        body.put("sourceVersions", List.of(Map.of("sourceId", "media.raw.b", "format", "LANCE", "snapshot", "7")));
        body.put("physicalRead", Map.of("contractVersion", "source-occurrence-locator-v1",
                "planSha256", DIGEST, "maxPageRows", 64));
        var server = server(exchange -> send(exchange, 200, body));
        try (var rest = rest(server)) {
            var version = rest.trainingDatasets().versionStatus(ID);
            assertThat(version.sourceVersions()).containsExactly(new SourceVersion("media.raw.b", "LANCE", "7"));
            assertThat(version.physicalRead().planSha256()).isEqualTo(DIGEST);
            assertThat(version.readCapability()).isEqualTo(DatasetReadCapability.SNAPSHOT_SQL);
        } finally {
            server.stop(0);
        }
    }

    private static Map<String, Object> snapshot(String state) {
        var body = common(state);
        body.put("readStrategy", "SNAPSHOT");
        body.put("readCapability", "SNAPSHOT_SQL");
        body.put("manifestSha256", "PUBLISHED".equals(state) ? DIGEST : null);
        return body;
    }

    private static Map<String, Object> materialized(String state) {
        var body = common(state);
        body.put("readStrategy", "MATERIALIZED");
        body.put("readCapability", "MATERIALIZED_RANGE");
        body.put("manifestSha256", null);
        body.put("orderVersion", DatasetVersionStatus.MATERIALIZED_ORDER_VERSION);
        body.put("epoch", 0);
        return body;
    }

    private static Map<String, Object> common(String state) {
        var body = new HashMap<String, Object>();
        body.put("catalog", ID.catalog());
        body.put("schema", ID.schema());
        body.put("name", ID.name());
        body.put("version", ID.version());
        body.put("state", state);
        body.put("schemaSha256", DIGEST);
        body.put("columns", List.of("id", "媒体"));
        body.put("retentionUntilEpochMs", 1L);
        body.put("generation", null);
        body.put("manifestSha256", null);
        body.put("splitRowCounts", null);
        body.put("orderVersion", null);
        body.put("epoch", null);
        body.put("jobId", null);
        body.put("sourceVersions", List.of(source("lake.raw.a"),
                Map.of("sourceId", "lance.db.records", "format", "LANCE", "snapshot", "1")));
        return body;
    }

    private static Map<String, Object> source(String name) {
        return Map.of("sourceId", name, "format", "ICEBERG", "snapshot", "9007199254740993");
    }

    private static HttpServer server(com.sun.net.httpserver.HttpHandler handler) throws IOException {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/training-datasets", handler);
        server.start();
        return server;
    }

    private static PangrovaRestClient rest(HttpServer server) {
        return PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                .coordinatorPort(server.getAddress().getPort()).requestTimeout(Duration.ofSeconds(5)).build();
    }

    private static Request capture(HttpExchange exchange) throws IOException {
        return new Request(exchange.getRequestMethod(), exchange.getRequestURI().getRawPath(),
                exchange.getRequestHeaders().getFirst("Authorization"), exchange.getRequestBody().readAllBytes().length);
    }

    private static void send(HttpExchange exchange, int status, Object payload) throws IOException {
        sendBytes(exchange, status, JsonMapperFactory.writer().writeValueAsBytes(payload));
    }

    private static void sendBytes(HttpExchange exchange, int status, byte[] payload) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, payload.length);
        exchange.getResponseBody().write(payload);
        exchange.close();
    }

    private record Request(String method, String path, String authorization, int bodyBytes) {}
}

package org.pangrova.client.cli;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.io.StringReader;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual CLI parser, local HTTP and Flight SDK, and completed local Arrow publication. */
class CliDatasetExportTest {
    private static final String DIGEST = "a".repeat(64);
    private static final String VERSION = "/v1/training-datasets/lake/training/samples/versions/7";

    @TempDir Path directory;

    @Test
    void exactLogicalRangeExportsActualPagesAndOneLocalReceipt() throws Exception {
        try (var fixture = new Fixture(true)) {
            Path output = directory.resolve("range.arrow");
            var receipt = execute(fixture, output, List.of("--dataset-start", "1", "--dataset-stop", "6",
                    "--dataset-columns", "[\"id\",\"payload\"]"));
            assertThat(receipt.path("strategy").asText()).isEqualTo("MATERIALIZED");
            assertThat(receipt.path("start").asLong()).isEqualTo(1);
            assertThat(receipt.path("stop").asLong()).isEqualTo(6);
            assertThat(receipt.path("observedRows").asLong()).isEqualTo(5);
            assertThat(receipt.path("manifestSha256").asText()).isEqualTo(DIGEST);
            assertThat(receipt.path("sourceVersions").size()).isEqualTo(2);
            assertThat(receipt.path("sha256").asText()).isEqualTo(Sha256Digests.sha256Hex(Files.readAllBytes(output)));
            assertThat(receipt.path("bytes").asLong()).isEqualTo(Files.size(output));
            assertIpc(output, List.of(1L, 2L, 3L, 4L, 5L));
            assertThat(fixture.events).containsExactly("GET", "PLAN", "OPEN", "FLIGHT", "STATUS", "CLOSE",
                    "PLAN", "OPEN", "FLIGHT", "STATUS", "CLOSE", "PLAN", "OPEN", "FLIGHT", "STATUS", "CLOSE");
            assertThat(fixture.active.get()).isNull();
            try (var paths = Files.list(directory)) {
                assertThat(paths.toList()).containsExactly(output);
            }
        }
    }

    @Test
    void retainedSnapshotExportsFullProjectionAndOnlyObservedRows() throws Exception {
        try (var fixture = new Fixture(false)) {
            Path output = directory.resolve("snapshot.arrow");
            var receipt = execute(fixture, output, List.of());
            assertThat(receipt.path("strategy").asText()).isEqualTo("SNAPSHOT");
            assertThat(receipt.path("start").isNull()).isTrue();
            assertThat(receipt.path("stop").isNull()).isTrue();
            assertThat(receipt.path("observedRows").asLong()).isEqualTo(3);
            assertThat(receipt.path("sha256").asText()).isEqualTo(Sha256Digests.sha256Hex(Files.readAllBytes(output)));
            assertIpc(output, List.of(0L, 1L, 2L));
            assertThat(fixture.events).containsExactly("GET", "OPEN", "FLIGHT", "STATUS", "CLOSE");
        }
    }

    private static com.fasterxml.jackson.databind.JsonNode execute(Fixture fixture, Path output, List<String> range)
            throws IOException {
        var args = new ArrayList<>(List.of("--host", "127.0.0.1", "--port",
                Integer.toString(fixture.rest.getAddress().getPort()), "--token", "dataset-export-fixture",
                "--query-timeout", "10s", "--dataset-action", "export", "--dataset-catalog", "lake",
                "--dataset-schema", "training", "--dataset-name", "samples", "--dataset-version", "7",
                "--dataset-output", output.toString()));
        args.addAll(range);
        var stdout = new ByteArrayOutputStream();
        var stderr = new ByteArrayOutputStream();
        try (var input = new BufferedReader(new StringReader(""));
                var out = new PrintStream(stdout, true, StandardCharsets.UTF_8);
                var err = new PrintStream(stderr, true, StandardCharsets.UTF_8)) {
            int result = PangrovaCli.execute(args.toArray(String[]::new), input, out, err);
            assertThat(result).as(stderr.toString(StandardCharsets.UTF_8)).isZero();
        }
        return JsonMapperFactory.reader().readTree(stdout.toByteArray());
    }

    private static void assertIpc(Path output, List<Long> expected) throws IOException {
        var actual = new ArrayList<Long>();
        try (var allocator = new RootAllocator(4L * 1024 * 1024); var input = Files.newInputStream(output);
                var stream = new ArrowStreamReader(input, allocator)) {
            var root = stream.getVectorSchemaRoot();
            assertThat(root.getSchema().getFields()).extracting(org.apache.arrow.vector.types.pojo.Field::getName)
                    .containsExactly("id", "payload");
            while (stream.loadNextBatch()) {
                var ids = (BigIntVector) root.getVector(0);
                var payloads = (VarBinaryVector) root.getVector(1);
                for (int i = 0; i < root.getRowCount(); i++) {
                    long id = ids.get(i);
                    actual.add(id);
                    assertThat(payloads.get(i)).containsExactly((byte) id);
                }
            }
        }
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    private static final class Fixture implements AutoCloseable {
        private final boolean materialized;
        private final RootAllocator allocator = new RootAllocator(4L * 1024 * 1024);
        private final FlightServer flight;
        private final HttpServer rest;
        private final AtomicReference<Page> active = new AtomicReference<>();
        private final List<String> events = new CopyOnWriteArrayList<>();
        private final long expires = Instant.now().plusSeconds(120).toEpochMilli();

        Fixture(boolean materialized) throws IOException {
            this.materialized = materialized;
            flight = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0), new Producer())
                    .build().start();
            rest = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            rest.createContext("/v1/training-datasets", this::dataset);
            rest.createContext("/v1/query/", this::status);
            rest.start();
        }

        private void dataset(HttpExchange exchange) throws IOException {
            String path = exchange.getRequestURI().getPath();
            if ("GET".equals(exchange.getRequestMethod())) {
                assertThat(path).isEqualTo(VERSION);
                events.add("GET");
                send(exchange, 200, metadata());
                return;
            }
            if ("DELETE".equals(exchange.getRequestMethod())) {
                var page = active.getAndSet(null);
                assertThat(page).isNotNull();
                assertThat(path).isEqualTo("/v1/training-datasets/reads/" + page.id());
                assertThat(page.sent().get()).isTrue();
                events.add("CLOSE");
                exchange.sendResponseHeaders(204, -1);
                exchange.close();
                return;
            }
            var body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
            if (path.endsWith("/next-page")) {
                assertThat(active.get()).isNull();
                events.add("PLAN");
                long start = body.path("start").asLong();
                long stop = Math.min(start + 2, body.path("stop").asLong());
                send(exchange, 200, Map.of("range", body, "pageStop", stop, "fullObjectBytes", 1024, "objectCount", 1));
                return;
            }
            assertThat(active.get()).isNull();
            boolean snapshot = path.endsWith("/open-snapshot");
            long start = snapshot ? 0 : body.path("start").asLong();
            long stop = snapshot ? 3 : body.path("stop").asLong();
            var page = new Page(UUID.randomUUID().toString(), start, stop, new AtomicBoolean());
            active.set(page);
            events.add("OPEN");
            var response = new HashMap<String, Object>();
            response.put("readId", page.id());
            response.put("resultEndpoint", endpoint(page));
            if (snapshot) {
                response.put("manifestSha256", DIGEST);
                response.put("admissionDeadlineEpochMs", expires - 60_000);
            } else {
                response.put("range", body);
                response.put("expiresAtEpochMs", expires - 60_000);
            }
            send(exchange, 200, response);
        }

        private void status(HttpExchange exchange) throws IOException {
            var page = active.get();
            assertThat(page).isNotNull();
            assertThat(page.sent().get()).isTrue();
            assertThat(exchange.getRequestURI().getPath()).isEqualTo("/v1/query/" + page.id() + "/state");
            events.add("STATUS");
            send(exchange, 200, Map.of("query_id", page.id(), "state", "FINISHED", "result_disposition", "STREAM",
                    "result_endpoint", endpoint(page), "version", 1, "drained", false));
        }

        private ResultEndpoint endpoint(Page page) {
            return new ResultEndpoint("127.0.0.1", flight.getPort(), page.id(), "grpc");
        }

        private Map<String, Object> metadata() {
            var body = new HashMap<String, Object>();
            body.put("catalog", "lake");
            body.put("schema", "training");
            body.put("name", "samples");
            body.put("version", 7);
            body.put("state", "PUBLISHED");
            body.put("readStrategy", materialized ? "MATERIALIZED" : "SNAPSHOT");
            body.put("readCapability", materialized ? "MATERIALIZED_RANGE" : "SNAPSHOT_SQL");
            body.put("manifestSha256", DIGEST);
            body.put("schemaSha256", DIGEST);
            body.put("columns", List.of("id", "payload"));
            body.put("retentionUntilEpochMs", expires);
            body.put("sourceVersions", List.of(Map.of("sourceId", "lake.raw.a", "format", "ICEBERG", "snapshot", "8"),
                    Map.of("sourceId", "lake.raw.b", "format", "PAIMON", "snapshot", "9")));
            body.put("splitRowCounts", materialized ? Map.of("all", 6) : null);
            body.put("orderVersion", materialized ? "artifact-manifest-order-v1" : null);
            body.put("epoch", materialized ? 0 : null);
            body.put("generation", materialized ? "fixture-generation" : null);
            body.put("jobId", materialized ? "fixture-job" : null);
            return body;
        }

        private static void send(HttpExchange exchange, int status, Object value) throws IOException {
            byte[] bytes = JsonMapperFactory.writer().writeValueAsBytes(value);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            try (exchange) {
                exchange.getResponseBody().write(bytes);
            }
        }

        private final class Producer extends NoOpFlightProducer {
            @Override
            public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
                var page = active.get();
                assertThat(new String(ticket.getBytes(), StandardCharsets.UTF_8)).isEqualTo(page.id());
                events.add("FLIGHT");
                try (var root = VectorSchemaRoot.of(new BigIntVector("id", allocator),
                        new VarBinaryVector("payload", allocator))) {
                    listener.start(root);
                    root.allocateNew();
                    int rows = Math.toIntExact(page.stop() - page.start());
                    for (int i = 0; i < rows; i++) {
                        long id = page.start() + i;
                        ((BigIntVector) root.getVector(0)).setSafe(i, id);
                        ((VarBinaryVector) root.getVector(1)).setSafe(i, new byte[]{(byte) id});
                    }
                    root.setRowCount(rows);
                    listener.putNext();
                    page.sent().set(true);
                    listener.completed();
                }
            }
        }

        @Override
        public void close() throws Exception {
            rest.stop(0);
            try {
                flight.close();
            } finally {
                allocator.close();
            }
        }
    }

    private record Page(String id, long start, long stop, AtomicBoolean sent) {}
}

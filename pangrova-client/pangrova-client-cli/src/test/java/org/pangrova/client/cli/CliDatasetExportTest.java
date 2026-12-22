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
import org.pangrova.common.client.dataset.DatasetPhysicalCheckpoint;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

    @Test
    void physicalDiscoveryAndReadOptionsNeverSelectAnArbitraryPositionOrLogicalOrdinal() {
        var start = new DatasetPhysicalCheckpoint(DIGEST, "b".repeat(64), -1, false);
        var advanced = new DatasetPhysicalCheckpoint(DIGEST, "b".repeat(64), 5, false);
        var base = List.of("--dataset-catalog", "lake", "--dataset-schema", "training",
                "--dataset-name", "samples", "--dataset-version", "7");
        var discovery = new ArrayList<>(base);
        discovery.addAll(List.of("--dataset-action", "physical-members", "--dataset-member-limit", "1",
                "--dataset-member-after", start.token()));
        PangrovaCli.parseArgs(discovery.toArray(String[]::new));
        discovery.set(discovery.size() - 1, advanced.token());
        assertThatThrownBy(() -> PangrovaCli.parseArgs(discovery.toArray(String[]::new)))
                .isInstanceOf(IllegalArgumentException.class);
        var read = new ArrayList<>(base);
        read.addAll(List.of("--dataset-action", "physical-page", "--dataset-columns", "[\"id\"]",
                "--dataset-output", "data.arrow", "--dataset-checkpoint-out", "candidate.json",
                "--dataset-page-rows", "2", "--dataset-member", start.token()));
        PangrovaCli.parseArgs(read.toArray(String[]::new));
        read.set(read.size() - 1, advanced.token());
        assertThatThrownBy(() -> PangrovaCli.parseArgs(read.toArray(String[]::new)))
                .isInstanceOf(IllegalArgumentException.class);
        read.set(read.size() - 1, start.token());
        read.addAll(List.of("--dataset-start", "1", "--dataset-stop", "4"));
        assertThatThrownBy(() -> PangrovaCli.parseArgs(read.toArray(String[]::new)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void independentPagesResumeTheOriginalRangeAndAdvanceOnlyAfterClose() throws Exception {
        try (var fixture = new Fixture(true)) {
            Path first = directory.resolve("first.json");
            Path second = directory.resolve("second.json");
            Path finalPage = directory.resolve("final.json");
            var page = page(fixture, null, first, 1, 6, "1", true);
            assertThat(page.path("start").asLong()).isEqualTo(1);
            assertThat(page.path("nextPosition").asLong()).isEqualTo(2);
            assertThat(page.path("complete").booleanValue()).isFalse();
            assertThat(page.path("fullObjectBytes").asLong()).isEqualTo(1024);
            assertThat(page.path("objectCount").asInt()).isEqualTo(1);
            assertThat(page.path("checkpointSha256").asText()).isEqualTo(
                    Sha256Digests.sha256Hex(Files.readAllBytes(first)));
            assertIpc(data(first), List.of(1L));
            String saved = Files.readString(first);
            var cursor = JsonMapperFactory.reader().readTree(saved);
            assertThat(cursor.path("checkpoint_version").asInt()).isEqualTo(2);
            assertThat(cursor.path("next_position").asLong()).isEqualTo(2);
            assertThat(cursor.path("range").path("start").asLong()).isEqualTo(1);
            assertThat(cursor.path("range").path("stop").asLong()).isEqualTo(6);
            assertThat(saved).doesNotContain("dataset-export-fixture", "ticket", "endpoint");
            LocalReceiptStore.requirePrivate(first);
            LocalReceiptStore.requirePrivate(data(first));
            page = page(fixture, first, second, 1, 6, Long.toString(Long.MAX_VALUE), true);
            assertThat(page.path("start").asLong()).isEqualTo(2);
            assertThat(page.path("nextPosition").asLong()).isEqualTo(4);
            assertThat(Files.readString(first)).isEqualTo(saved);
            assertIpc(data(second), List.of(2L, 3L));
            page = page(fixture, second, finalPage, 1, 6, "3", true);
            assertThat(page.path("nextPosition").asLong()).isEqualTo(6);
            assertThat(page.path("complete").asBoolean()).isTrue();
            assertIpc(data(finalPage), List.of(4L, 5L));
            assertThat(fixture.events).containsExactly(
                    "GET", "PLAN", "OPEN", "FLIGHT", "STATUS", "CLOSE",
                    "GET", "PLAN", "OPEN", "FLIGHT", "STATUS", "CLOSE",
                    "GET", "PLAN", "OPEN", "FLIGHT", "STATUS", "CLOSE");
            fixture.events.clear();
            page(fixture, finalPage, directory.resolve("extra.json"), 1, 6, "1", false);
            assertThat(fixture.events).containsExactly("GET");
        }
    }

    @Test
    void refusesChangedBoundsCheckpointAndExistingDestinationBeforePlanning() throws Exception {
        try (var fixture = new Fixture(true)) {
            Path first = directory.resolve("checkpoint.json");
            Path absent = directory.resolve("resume.json");
            page(fixture, null, first, 1, 6, "1", true);
            fixture.events.clear();
            page(fixture, first, absent, 2, 6, "1", false);
            page(fixture, first, absent, 1, 5, "1", false);
            String saved = Files.readString(first);
            Files.writeString(first, saved.replace(DIGEST, "b".repeat(64)));
            page(fixture, first, absent, 1, 6, "1", false);
            Files.writeString(first, saved.replace("[\"id\",\"payload\"]", "[\"payload\",\"id\"]"));
            page(fixture, first, absent, 1, 6, "1", false);
            Files.writeString(first, saved);
            Files.writeString(absent, "existing candidate");
            run(fixture, data(absent), "page", List.of("--dataset-start", "1", "--dataset-stop", "6",
                    "--dataset-checkpoint-in", first.toString(), "--dataset-checkpoint-out", absent.toString()), false);
            assertThat(Files.readString(absent)).isEqualTo("existing candidate");
            assertThat(data(absent)).doesNotExist();
            assertThat(fixture.events).containsOnly("GET");
            try (var files = Files.list(directory)) {
                assertThat(files.toList()).containsExactlyInAnyOrder(first, data(first), absent);
            }
        }
    }

    @Test
    void pageRequiresMaterializationAndCompleteReadLifecycle() throws Exception {
        Path checkpoint = directory.resolve("incomplete.json");
        try (var fixture = new Fixture(false)) {
            page(fixture, null, checkpoint, 1, 6, "1", false);
            assertThat(fixture.events).containsExactly("GET");
        }
        try (var fixture = new Fixture(true)) {
            fixture.rejectClose = true;
            page(fixture, null, checkpoint, 1, 6, "1", false);
            assertThat(fixture.events).containsExactly("GET", "PLAN", "OPEN", "FLIGHT", "STATUS", "CLOSE");
            try (var files = Files.list(directory)) {
                assertThat(files.toList()).isEmpty();
            }
        }
    }

    private static Path data(Path checkpoint) {
        return checkpoint.resolveSibling(checkpoint.getFileName() + ".arrow");
    }

    private static com.fasterxml.jackson.databind.JsonNode page(Fixture fixture, Path previous, Path candidate,
            int start, int stop, String limit, boolean success) throws IOException {
        var options = new ArrayList<>(List.of("--dataset-start", Integer.toString(start), "--dataset-stop",
                Integer.toString(stop), "--dataset-page-rows", limit, "--dataset-checkpoint-out", candidate.toString()));
        if (previous != null) options.addAll(List.of("--dataset-checkpoint-in", previous.toString()));
        var result = run(fixture, data(candidate), "page", options, success);
        if (!success) {
            assertThat(candidate).doesNotExist();
            assertThat(data(candidate)).doesNotExist();
        }
        return result;
    }

    private static com.fasterxml.jackson.databind.JsonNode execute(Fixture fixture, Path output, List<String> range)
            throws IOException {
        return run(fixture, output, "export", range, true);
    }

    private static com.fasterxml.jackson.databind.JsonNode run(Fixture fixture, Path output, String action,
            List<String> range, boolean expectSuccess) throws IOException {
        var args = new ArrayList<>(List.of("--host", "127.0.0.1", "--port",
                Integer.toString(fixture.rest.getAddress().getPort()), "--token", "dataset-export-fixture",
                "--query-timeout", "10s", "--dataset-action", action, "--dataset-catalog", "lake",
                "--dataset-schema", "training", "--dataset-name", "samples", "--dataset-version", "7",
                "--dataset-output", output.toString()));
        args.addAll(range);
        var stdout = new ByteArrayOutputStream();
        var stderr = new ByteArrayOutputStream();
        try (var input = new BufferedReader(new StringReader(""));
                var out = new PrintStream(stdout, true, StandardCharsets.UTF_8);
                var err = new PrintStream(stderr, true, StandardCharsets.UTF_8)) {
            int result = PangrovaCli.execute(args.toArray(String[]::new), input, out, err);
            if (!expectSuccess) {
                assertThat(result).isNotZero();
                assertThat(stdout.size()).isZero();
                return null;
            }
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
        private volatile boolean rejectClose;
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
                exchange.sendResponseHeaders(rejectClose ? 409 : 204, -1);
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

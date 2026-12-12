package org.pangrova.client.cli;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.io.StringReader;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/** Normal interactive query uses the actual HTTP client and Arrow Flight transport. */
class CliResultPresentationTest {
    @Test
    void shellPresentsTwoBoundedPagesFromTwoFlightBatches() throws Exception {
        var submitted = new AtomicReference<String>();
        var streams = new AtomicInteger();
        var statusReads = new AtomicInteger();
        var completed = new AtomicBoolean();
        try (var allocator = new RootAllocator(16L * 1024 * 1024)) {
            var producer = new NoOpFlightProducer() {
                @Override
                public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
                    streams.incrementAndGet();
                    try (var root = VectorSchemaRoot.of(new IntVector("id", allocator),
                            new VarCharVector("label", allocator))) {
                        var ids = (IntVector) root.getVector("id");
                        var labels = (VarCharVector) root.getVector("label");
                        root.allocateNew();
                        listener.start(root);
                        for (int batch = 0; batch < 2; batch++) {
                            for (int row = 0; row < 80; row++) {
                                int value = batch * 80 + row;
                                ids.setSafe(row, value);
                                labels.setSafe(row, ("湖" + value).getBytes(StandardCharsets.UTF_8));
                            }
                            root.setRowCount(80);
                            listener.putNext();
                        }
                        completed.set(true);
                        listener.completed();
                    } catch (RuntimeException failure) {
                        listener.error(failure);
                    }
                }
            };
            try (var flight = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                    producer).build().start()) {
                var endpoint = new ResultEndpoint("127.0.0.1", flight.getPort(), "presentation", "grpc");
                var http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
                http.createContext("/v1/query/submit", exchange -> {
                    submitted.set(JsonMapperFactory.reader().readTree(exchange.getRequestBody())
                            .get("query").asText());
                    reply(exchange, Map.of("query_id", "presentation", "state", "RUNNING",
                            "result_disposition", "STREAM", "result_endpoint", endpoint));
                });
                http.createContext("/v1/query/presentation/state", exchange -> {
                    statusReads.incrementAndGet();
                    reply(exchange, Map.of("query_id", "presentation", "state", completed.get() ? "FINISHED" : "RUNNING",
                            "result_disposition", "STREAM", "result_endpoint", endpoint,
                            "version", completed.get() ? 2 : 1, "drained", completed.get()));
                });
                http.start();
                try (var reader = new BufferedReader(new StringReader("SELECT id, label FROM sample;\nexit\n"));
                        var bytes = new ByteArrayOutputStream();
                        var out = new PrintStream(bytes, true, StandardCharsets.UTF_8)) {
                    PangrovaCli.run(new String[]{"--host", "127.0.0.1", "--port",
                            Integer.toString(http.getAddress().getPort())}, reader, out);
                    var text = bytes.toString(StandardCharsets.UTF_8);
                    assertThat(submitted.get()).isEqualTo("SELECT id, label FROM sample");
                    assertThat(streams.get()).isEqualTo(1);
                    assertThat(statusReads.get()).isPositive();
                    assertThat(completed.get()).isTrue();
                    assertThat(text).contains("湖0", "湖127", "湖128", "湖159", "160 rows");
                    assertThat(text.lines().filter(line -> line.startsWith("| id") && line.contains("label")).count())
                            .isEqualTo(2);
                    assertThat(text.lines().filter(line -> line.startsWith("|") && line.contains("湖")).count())
                            .isEqualTo(160);
                } finally {
                    http.stop(0);
                }
            }
        }
    }

    private static void reply(HttpExchange exchange, Map<String, ?> value) throws IOException {
        var bytes = JsonMapperFactory.writer().writeValueAsBytes(value);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, bytes.length);
        try (exchange) {
            exchange.getResponseBody().write(bytes);
        }
    }
}

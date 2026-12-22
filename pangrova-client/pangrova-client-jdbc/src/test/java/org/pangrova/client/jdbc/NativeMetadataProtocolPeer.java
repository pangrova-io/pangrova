package org.pangrova.client.jdbc;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.SubmitQueryRequest;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.client.security.ResultTransportSecurity;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual local HTTP/Arrow Flight transport with exactly one available metadata query slot. */
final class NativeMetadataProtocolPeer implements AutoCloseable {
    private static final String TOKEN = "jdbc-metadata-fixture";
    private static final String HOST = "localhost";
    static final String CATALOGS = "SHOW CATALOGS";
    static final String SCHEMAS = "SHOW SCHEMAS IN \"lakehouse\"";
    static final String TABLES = "SHOW TABLES IN \"lakehouse\".\"public\"";
    static final String EMPTY_TABLES = "SHOW TABLES IN \"lakehouse\".\"empty\"";
    static final String ORDERS = "DESCRIBE TABLE \"lakehouse\".\"public\".\"orders\"";
    private final AtomicInteger pendingDrainPolls = new AtomicInteger();
    private final RootAllocator allocator = new RootAllocator(64L * 1024 * 1024);
    private final Map<String, SchemaRows> relations = new ConcurrentHashMap<>();
    private final Map<String, HttpFailure> failures = new ConcurrentHashMap<>();
    private final Map<String, Query> queries = new ConcurrentHashMap<>();
    private final AtomicReference<Query> active = new AtomicReference<>();
    private final List<SubmitQueryRequest> submissions = new CopyOnWriteArrayList<>();
    private final AtomicInteger overlapping = new AtomicInteger();
    private final AtomicInteger cancelCount = new AtomicInteger();
    private final TestTlsAuthority authority;
    private final Path trustStore;
    private FlightServer flight;
    private HttpServer http;

    NativeMetadataProtocolPeer() throws Exception {
        this(null, null, null);
    }

    NativeMetadataProtocolPeer(TestTlsAuthority authority, TestTlsAuthority.Identity identity, Path trustStore)
            throws Exception {
        this.authority = authority;
        this.trustStore = trustStore;
        names(CATALOGS, "catalog_name", "lakehouse");
        names(SCHEMAS, "schema_name", "public", "empty");
        names(TABLES, "table_name", "orders");
        names(EMPTY_TABLES, "table_name");
        describe(ORDERS, List.of(List.of("order_id", "BIGINT"), List.of("customer_name", "VARCHAR"),
                List.of("amount", "DECIMAL(12,2)"), List.of("unqualified_decimal", "DECIMAL")));
        try {
            var location = identity == null ? Location.forGrpcInsecure(HOST, 0) : Location.forGrpcTls(HOST, 0);
            var builder = FlightServer.builder(allocator, location, new Producer());
            if (identity != null) builder.useTls(identity.certificateChain().toFile(), identity.privateKey().toFile());
            flight = builder.build().start();
            if (identity == null) {
                http = HttpServer.create(new InetSocketAddress(HOST, 0), 0);
            } else {
                HttpsServer https = HttpsServer.create(new InetSocketAddress(HOST, 0), 0);
                https.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(authority.root(),
                        identity)));
                http = https;
            }
            http.createContext("/v1/server/info", exchange -> reply(exchange, 200, Map.of(
                    "server_name", "Pangrova", "server_version", "7.23.4-SNAPSHOT",
                    "api_version", 3, "min_api_version", 2)));
            http.createContext("/v1/health", exchange -> reply(exchange, 200, Map.of("status", "healthy")));
            http.createContext("/v1/query/submit", this::submit);
            http.createContext("/v1/query/", this::request);
            http.start();
        } catch (Exception | Error failure) {
            try {
                close();
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    int port() { return http.getAddress().getPort(); }

    PangrovaConnection connect() {
        var builder = PangrovaRestClient.builder().coordinatorHost(HOST).coordinatorPort(port())
                .authentication(ClientAuthentication.bearer(TOKEN)).retryPolicy(RetryPolicy.NONE)
                .requestTimeout(Duration.ofSeconds(20));
        if (authority != null) {
            builder.useTls(true).trustStorePath(trustStore.toString()).trustStorePassword("changeit")
                    .resultTransportSecurity(new ResultTransportSecurity(true, authority.root(), null, null));
        }
        return new PangrovaConnection(builder.build(), null);
    }

    void names(String command, String column, String... values) {
        relations.put(command, new SchemaRows(List.of(column),
                java.util.Arrays.stream(values).map(List::of).toList(), false));
    }

    void describe(String command, List<List<String>> rows) {
        relations.put(command, new SchemaRows(List.of("column_name", "data_type"), rows, false));
    }

    void delayPhysicalDrain(int polls) {
        pendingDrainPolls.set(polls);
    }

    void failAfterRows(String command) {
        var row = relations.get(command);
        relations.put(command, new SchemaRows(row.columns(), row.rows(), true));
    }

    void failure(String command, int status, String body) {
        failures.put(command, new HttpFailure(status, body));
    }

    List<String> commands() { return submissions.stream().map(SubmitQueryRequest::query).toList(); }
    int cancellations() { return cancelCount.get(); }
    void assertSequentialDrain() {
        assertThat(overlapping).hasValue(0);
        assertThat(active.get()).isNull();
        assertThat(submissions).allSatisfy(request -> {
            assertThat(request.sqlSession()).isNull();
            assertThat(request.sessionProperties()).isEmpty();
        });
    }

    private void submit(HttpExchange exchange) throws IOException {
        requireAuthentication(exchange);
        var command = JsonMapperFactory.create().readValue(exchange.getRequestBody(), SubmitQueryRequest.class);
        submissions.add(command);
        var failure = failures.get(command.query());
        if (failure != null) {
            byte[] bytes = failure.body().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(failure.status(), bytes.length);
            try (exchange) {
                exchange.getResponseBody().write(bytes);
            }
            return;
        }
        SchemaRows rows = relations.get(command.query());
        if (rows == null) {
            reply(exchange, 400, Map.of("error_code", "FIXTURE_UNKNOWN_SQL", "message", "Unexpected native metadata"));
            return;
        }
        Query query = new Query(rows);
        if (!active.compareAndSet(null, query)) {
            overlapping.incrementAndGet();
            reply(exchange, 503, Map.of("error_code", "FIXTURE_CAPACITY", "message", "One owned metadata slot"));
            return;
        }
        queries.put(query.id, query);
        reply(exchange, 200, new SubmitQueryResponse(query.id, "QUEUED", ResultDisposition.PENDING,
                null, List.of(), new QueryOwnerEndpoint("jdbc-metadata-owner", "generation-1", HOST, port())));
    }

    private void request(HttpExchange exchange) throws IOException {
        requireAuthentication(exchange);
        String[] path = exchange.getRequestURI().getPath().split("/");
        Query query = queries.get(path[3]);
        if (query == null) {
            reply(exchange, 404, Map.of("error_code", "UNKNOWN_QUERY", "message", "No fixture query"));
            return;
        }
        if ("cancel".equals(path[4])) {
            cancelCount.incrementAndGet();
            query.cancelled = true;
            active.compareAndSet(query, null);
            reply(exchange, 202, Map.of("query_id", query.id, "cancelled", true, "outcome", "CANCEL_ACCEPTED"));
            return;
        }
        String parameters = exchange.getRequestURI().getRawQuery();
        if (query.sent && parameters != null && parameters.contains("until=DRAINED")
                && pendingDrainPolls.getAndUpdate(remaining -> Math.max(0, remaining - 1)) == 0) {
            query.drained = true;
            active.compareAndSet(query, null);
        }
        if (query.sent && query.rows.failAfterRows()) {
            active.compareAndSet(query, null);
            reply(exchange, 200, Map.of("query_id", query.id, "state", "FAILED", "result_disposition", "NONE",
                    "version", 2, "drained", true, "error", Map.of("error_code", "FIXTURE_METADATA_FAILED",
                            "message", "Actual terminal metadata failure")));
            return;
        }
        if (query.cancelled) {
            reply(exchange, 200, Map.of("query_id", query.id, "state", "CANCELLED", "result_disposition", "NONE",
                    "version", 3, "drained", true));
            return;
        }
        reply(exchange, 200, Map.of("query_id", query.id, "state", query.sent ? "FINISHED" : "RUNNING",
                "result_disposition", "STREAM", "result_endpoint",
                new ResultEndpoint(HOST, flight.getPort(), query.id, authority == null ? "grpc" : "grpc+tls"),
                "version", query.drained ? 3 : query.sent ? 2 : 1, "drained", query.drained));
    }

    private void requireAuthentication(HttpExchange exchange) {
        // DriverManager's unauthenticated local fixture is permitted; the typed TLS connection always carries TOKEN.
        if (authority != null) {
            assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isEqualTo("Bearer " + TOKEN);
        }
    }

    private static void reply(HttpExchange exchange, int status, Object body) throws IOException {
        byte[] bytes = JsonMapperFactory.writer().writeValueAsBytes(body);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (exchange) {
            exchange.getResponseBody().write(bytes);
        }
    }

    private record SchemaRows(List<String> columns, List<List<String>> rows, boolean failAfterRows) {}

    private record HttpFailure(int status, String body) {}

    private static final class Query {
        private final String id = UUID.randomUUID().toString();
        private final SchemaRows rows;
        private volatile boolean sent;
        private volatile boolean drained;
        private volatile boolean cancelled;

        Query(SchemaRows rows) { this.rows = rows; }
    }

    private final class Producer extends NoOpFlightProducer {
        @Override
        public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
            var query = queries.get(new String(ticket.getBytes(), StandardCharsets.UTF_8));
            var columns = query.rows.columns().stream().map(name -> new VarCharVector(name, allocator))
                    .toArray(VarCharVector[]::new);
            try (var root = VectorSchemaRoot.of(columns)) {
                root.allocateNew();
                listener.start(root);
                var rows = query.rows.rows();
                for (int start = 0; start < rows.size(); start += 256) {
                    int count = Math.min(256, rows.size() - start);
                    for (int row = 0; row < count; row++) {
                        for (int column = 0; column < columns.length; column++) {
                            columns[column].setSafe(row, rows.get(start + row).get(column)
                                    .getBytes(StandardCharsets.UTF_8));
                        }
                    }
                    root.setRowCount(count);
                    listener.putNext();
                }
                query.sent = true;
                listener.completed();
            } catch (RuntimeException failure) {
                listener.error(failure);
            }
        }
    }

    @Override
    public void close() throws Exception {
        if (http != null) http.stop(0);
        try {
            if (flight != null) flight.close();
        } finally {
            allocator.close();
        }
    }
}

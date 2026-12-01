package org.pangrova.client.http;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.jupiter.api.Test;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.metadata.MetadataTableIdentifier;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CatalogMetadataClientFlightTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(15);
    private static final String TOKEN = "catalog-fixture";
    private static final MetadataTableIdentifier TABLE = new MetadataTableIdentifier(List.of("lake", "raw"), "items");

    @Test
    void actualArrowCoreMetadataAndSingleSlotCatalogTraversal() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var metadata = client.catalogMetadata();
            assertThat(read(metadata.listCatalogs(TIMEOUT))).containsExactly("lake", "湖");
            assertThat(read(metadata.listSchemas("lake", "raw%", TIMEOUT))).containsExactly("raw", "raw_archive");
            try (var tables = metadata.listTables(List.of("lake"), "raw%", "a\\_%", TIMEOUT)) {
                assertThat(tables.next()).isTrue();
                assertThat(tables.row()).isEqualTo(new MetadataTableIdentifier(List.of("lake", "raw"), "a_one"));
                assertThat(tables.next()).isTrue();
                assertThat(tables.row()).isEqualTo(new MetadataTableIdentifier(List.of("lake", "raw_archive"), "a_two"));
                assertThat(tables.next()).isFalse();
                assertThat(tables.complete()).isTrue();
            }
            assertThat(read(metadata.describeTable(TABLE, TIMEOUT))).containsExactly(
                    new CatalogMetadataClient.ColumnDescription("id", "BIGINT"),
                    new CatalogMetadataClient.ColumnDescription("media", "STRUCT"));
            assertThat(read(metadata.listColumns(TABLE, "m%", TIMEOUT))).containsExactly(
                    new CatalogMetadataClient.ColumnDescription("media", "STRUCT"));
            assertThat(read(metadata.describeTableExtended(TABLE, TIMEOUT))).containsExactly(
                    new CatalogMetadataClient.ExtendedColumnDescription("id", "BIGINT", null),
                    new CatalogMetadataClient.ExtendedColumnDescription("media", "STRUCT",
                            CatalogMetadataClient.FileStorage.MANAGED));
            assertThat(read(metadata.describeCatalog("lake", TIMEOUT))).containsExactly(
                    new CatalogMetadataClient.CatalogDescription("lake", "ICEBERG", "iceberg", "ACTIVE", 3));
            assertThat(fixture.sql).containsExactly("SHOW CATALOGS", "SHOW SCHEMAS IN \"lake\"",
                    "SHOW SCHEMAS IN \"lake\"", "SHOW TABLES IN \"lake\".\"raw\"",
                    "SHOW TABLES IN \"lake\".\"raw_archive\"", "DESCRIBE TABLE \"lake\".\"raw\".\"items\"",
                    "DESCRIBE TABLE \"lake\".\"raw\".\"items\"",
                    "DESCRIBE TABLE \"lake\".\"raw\".\"items\" EXTENDED", "DESCRIBE CATALOG \"lake\"");
            assertThat(fixture.overlappingSubmissions).hasValue(0);
            assertThat(fixture.cancellations).hasValue(0);
            assertThat(fixture.peakActive).hasValue(1);
            assertThat(fixture.active.get()).isNull();
        }
    }

    @Test
    void explicitManifestLimitCancelsOwnedSchemaQueryWithoutStartingAnyTableQuery() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var options = new CatalogMetadataClient.TableScanOptions(null, null, 1, 4096, TIMEOUT);
            assertThatThrownBy(() -> client.catalogMetadata().listTables(List.of("lake"), options))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("CATALOG_SCHEMA_MANIFEST_LIMIT"));
            assertThat(fixture.sql).containsExactly("SHOW SCHEMAS IN \"lake\"");
            assertThat(fixture.cancellations).hasValue(1);
        }
    }

    @Test
    void exactSchemaExclusionIsLocalAndByteManifestLimitDoesNotAdmitTables() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            try (var excluded = client.catalogMetadata().listTables(List.of("lake", "raw"), "other%", null,
                    TIMEOUT)) {
                assertThat(excluded.next()).isFalse();
                assertThat(excluded.complete()).isTrue();
            }
            assertThat(fixture.sql).isEmpty();
            var options = new CatalogMetadataClient.TableScanOptions(null, null, 4, 3, TIMEOUT);
            assertThatThrownBy(() -> client.catalogMetadata().listTables(List.of("lake"), options))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("CATALOG_SCHEMA_MANIFEST_LIMIT"));
            assertThat(fixture.sql).containsExactly("SHOW SCHEMAS IN \"lake\"");
            assertThat(fixture.cancellations).hasValue(1);
        }
    }

    @Test
    void actualFlightEofDoesNotConcealFailedQueryTerminal() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.failAfterStream = true;
            try (var cursor = client.catalogMetadata().listCatalogs(TIMEOUT)) {
                assertThat(cursor.next()).isTrue();
                assertThat(cursor.next()).isTrue();
                assertThatThrownBy(cursor::next).isInstanceOfSatisfying(PangrovaClientException.class,
                        failure -> assertThat(failure.errorCode()).isEqualTo("METADATA_FIXTURE_FAILED"));
                assertThat(cursor.completion()).isEmpty();
            }
            assertThat(fixture.cancellations).hasValue(0);
        }
    }

    @Test
    void earlyCloseOfActualFlightCancelsOwnedQueryOnceWithoutInventingDrain() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.leaveOpen = true;
            var cursor = client.catalogMetadata().listCatalogs(TIMEOUT);
            assertThat(cursor.next()).isTrue();
            cursor.close();
            cursor.close();
            assertThat(cursor.completion()).isEmpty();
            assertThat(fixture.streamCancelled.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(fixture.cancellations).hasValue(1);
        }
    }

    @Test
    void explicitCancelThenCloseDoesNotReplayTheOwnedCancellation() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.leaveOpen = true;
            var cursor = client.catalogMetadata().listCatalogs(TIMEOUT);
            assertThat(cursor.next()).isTrue();
            assertThat(cursor.cancel()).isEqualTo(org.pangrova.common.client.enums.CancelOutcome.CANCEL_ACCEPTED);
            cursor.close();
            assertThat(cursor.completion()).isEmpty();
            assertThat(fixture.cancellations).hasValue(1);
            assertThat(fixture.streamCancelled.await(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void actualWrongArrowSchemaIsRejectedWithoutPublishingRows() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.wrongSchema = true;
            assertThatThrownBy(() -> client.catalogMetadata().listCatalogs(TIMEOUT))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("INVALID_CATALOG_METADATA"));
            assertThat(fixture.cancellations).hasValue(1);
        }
    }

    private static <T> List<T> read(CatalogMetadataCursor<T> cursor) {
        try (cursor) {
            List<T> rows = new ArrayList<>();
            while (cursor.next()) rows.add(cursor.row());
            assertThat(cursor.completion()).isPresent();
            assertThat(cursor.completion().orElseThrow().state()).isEqualTo("FINISHED");
            assertThat(cursor.awaitDrained().drained()).isTrue();
            return rows;
        }
    }

    private record Data(List<String> columns, List<List<Object>> rows) {}

    private static final class Query {
        final String id = UUID.randomUUID().toString();
        final Data data;
        volatile boolean sent;
        volatile boolean cancelled;
        volatile boolean drained;

        Query(Data data) {
            this.data = data;
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final RootAllocator allocator = new RootAllocator(32L * 1024 * 1024);
        private final ExecutorService writer = Executors.newSingleThreadExecutor();
        private final Map<String, Query> queries = new ConcurrentHashMap<>();
        private final AtomicReference<Query> active = new AtomicReference<>();
        private final CountDownLatch streamCancelled = new CountDownLatch(1);
        private final List<String> sql = new CopyOnWriteArrayList<>();
        private final AtomicInteger overlappingSubmissions = new AtomicInteger();
        private final AtomicInteger peakActive = new AtomicInteger();
        private final AtomicInteger cancellations = new AtomicInteger();
        private final FlightServer flight;
        private final HttpServer http;
        private volatile boolean leaveOpen;
        private volatile boolean failAfterStream;
        private volatile boolean wrongSchema;

        Fixture() throws Exception {
            flight = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                    new Producer()).build().start();
            http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            http.createContext("/v1/query/submit", this::submit);
            http.createContext("/v1/query/", this::request);
            http.start();
        }

        PangrovaRestClient client() {
            return PangrovaRestClient.builder().coordinatorHost("127.0.0.1").coordinatorPort(http.getAddress().getPort())
                    .authentication(ClientAuthentication.bearer(TOKEN)).build();
        }

        private void submit(HttpExchange exchange) throws IOException {
            requireAuthentication(exchange);
            String command = JsonMapperFactory.reader().readTree(exchange.getRequestBody()).get("query").textValue();
            var query = new Query(data(command));
            if (!active.compareAndSet(null, query)) {
                overlappingSubmissions.incrementAndGet();
                reply(exchange, 503, Map.of("error_code", "FIXTURE_CAPACITY", "message", "single query slot owned"));
                return;
            }
            peakActive.accumulateAndGet(1, Math::max);
            sql.add(command);
            queries.put(query.id, query);
            reply(exchange, 200, new SubmitQueryResponse(query.id, "QUEUED", ResultDisposition.PENDING,
                    null, List.of(), new QueryOwnerEndpoint("fixture-owner", "fixture-generation", "127.0.0.1",
                    http.getAddress().getPort())));
        }

        private void request(HttpExchange exchange) throws IOException {
            requireAuthentication(exchange);
            String[] path = exchange.getRequestURI().getPath().split("/");
            Query query = queries.get(path[3]);
            assertThat(query).isNotNull();
            if ("cancel".equals(path[4])) {
                cancellations.incrementAndGet();
                query.cancelled = true;
                reply(exchange, 202, Map.of("query_id", query.id, "cancelled", true, "outcome", "CANCEL_ACCEPTED"));
            } else {
                String parameters = exchange.getRequestURI().getRawQuery();
                if (query.sent && parameters.contains("until=DRAINED")) {
                    query.drained = true;
                    active.compareAndSet(query, null);
                }
                if (query.sent && failAfterStream) {
                    reply(exchange, 200, Map.of("query_id", query.id, "state", "FAILED", "result_disposition", "NONE",
                            "version", 2, "drained", false, "error", Map.of("error_code", "METADATA_FIXTURE_FAILED",
                                    "message", "Actual final fixture query failure")));
                    return;
                }
                reply(exchange, 200, Map.of("query_id", query.id, "state", query.sent ? "FINISHED" : "RUNNING",
                        "result_disposition", "STREAM", "result_endpoint",
                        new ResultEndpoint("127.0.0.1", flight.getPort(), query.id, "grpc"),
                        "version", query.drained ? 3 : query.sent ? 2 : 1, "drained", query.drained));
            }
        }

        private static void requireAuthentication(HttpExchange exchange) {
            assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isEqualTo("Bearer " + TOKEN);
        }

        private Data data(String command) {
            return switch (command) {
                case "SHOW CATALOGS" -> names(wrongSchema ? "incorrect_name" : "catalog_name", "lake", "湖");
                case "SHOW SCHEMAS IN \"lake\"" -> names("schema_name", "raw", "other", "raw_archive");
                case "SHOW TABLES IN \"lake\".\"raw\"" -> names("table_name", "a_one", "beta");
                case "SHOW TABLES IN \"lake\".\"raw_archive\"" -> names("table_name", "a_two");
                case "DESCRIBE TABLE \"lake\".\"raw\".\"items\"" -> new Data(List.of("column_name", "data_type"),
                        List.of(List.of("id", "BIGINT"), List.of("media", "STRUCT")));
                case "DESCRIBE TABLE \"lake\".\"raw\".\"items\" EXTENDED" ->
                        new Data(List.of("column_name", "data_type", "file_storage"),
                                List.of(java.util.Arrays.asList("id", "BIGINT", null),
                                        List.of("media", "STRUCT", "MANAGED")));
                case "DESCRIBE CATALOG \"lake\"" -> new Data(List.of("catalog_name", "catalog_type", "provider",
                        "catalog_state", "revision"), List.of(List.of("lake", "ICEBERG", "iceberg", "ACTIVE", 3L)));
                default -> throw new IllegalArgumentException("Unexpected legitimate metadata statement");
            };
        }

        private static Data names(String column, String... names) {
            return new Data(List.of(column), java.util.Arrays.stream(names)
                    .map(name -> List.<Object>of(name)).toList());
        }

        private final class Producer extends NoOpFlightProducer {
            @Override
            public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
                Query query = queries.get(new String(ticket.getBytes(), StandardCharsets.UTF_8));
                listener.setOnCancelHandler(streamCancelled::countDown);
                writer.execute(() -> write(query, listener));
            }

            private void write(Query query, ServerStreamListener listener) {
                FieldVector[] vectors = query.data.columns().stream().map(name -> "revision".equals(name)
                        ? new BigIntVector(name, allocator) : new VarCharVector(name, allocator)).toArray(FieldVector[]::new);
                try (var root = VectorSchemaRoot.of(vectors)) {
                    root.allocateNew();
                    listener.start(root);
                    for (int row = 0; row < query.data.rows().size(); row++) {
                        for (int column = 0; column < vectors.length; column++) {
                            Object value = query.data.rows().get(row).get(column);
                            if (vectors[column] instanceof BigIntVector longs) {
                                longs.setSafe(row, (Long) value);
                            } else if (vectors[column] instanceof VarCharVector text) {
                                if (value == null) text.setNull(row);
                                else text.setSafe(row, ((String) value).getBytes(StandardCharsets.UTF_8));
                            } else {
                                throw new IllegalStateException("Unexpected test vector");
                            }
                        }
                    }
                    root.setRowCount(query.data.rows().size());
                    listener.putNext();
                    if (leaveOpen) {
                        if (!streamCancelled.await(5, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("Owned Flight stream was not cancelled");
                        }
                        return;
                    }
                    query.sent = true;
                    listener.completed();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    listener.error(interrupted);
                } catch (RuntimeException failure) {
                    listener.error(failure);
                }
            }
        }

        private static void reply(HttpExchange exchange, int status, Object value) throws IOException {
            byte[] bytes = JsonMapperFactory.writer().writeValueAsBytes(value);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            try (exchange) {
                exchange.getResponseBody().write(bytes);
            }
        }

        @Override
        public void close() throws Exception {
            http.stop(0);
            flight.close();
            writer.shutdownNow();
            assertThat(writer.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            allocator.close();
        }
    }
}

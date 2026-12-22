package org.pangrova.client.jdbc;

import org.pangrova.testing.testkit.result.enums.ResultScalarType;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.client.query.SubmitQueryRequest;
import org.pangrova.common.client.query.SqlSessionOpenRequest;
import org.pangrova.common.client.query.SqlSessionSelection;
import org.pangrova.testing.testkit.result.TestResultEndpoint;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration test simulating DBeaver and IntelliJ JDBC connection patterns.
 *
 * <p>Validates the full BI tool workflow:</p>
 * <ol>
 *   <li>Connection establishment via DriverManager.getConnection</li>
 *   <li>DatabaseMetaData discovery (getCatalogs, getSchemas, getTables, getColumns)</li>
 *   <li>PreparedStatement execution with parameterized queries</li>
 *   <li>ResultSet iteration</li>
 *   <li>Connection close</li>
 * </ol>
 *
 * <p>Uses real HTTP protocol inputs and SDK result transport. This does not prove
 * a deployed Coordinator, authenticated metadata authorization, or Native SQL execution.</p>
 */
@DisplayName("BI Tool Connection Integration (DBeaver/IntelliJ patterns)")
class BiToolConnectionIntegrationTest {

    private HttpServer httpServer;
    private TestResultEndpoint resultServer;
    private MetadataProtocolPeer metadataPeer;
    private int httpPort;

    @BeforeEach
    void setUp() throws Exception {
        metadataPeer = new MetadataProtocolPeer();
        httpServer = metadataPeer.server();
        httpPort = metadataPeer.port();
    }

    @AfterEach
    void tearDown() throws Exception {
        Exception failure = null;
        try {
            if (metadataPeer != null) metadataPeer.close();
        } catch (Exception cleanup) {
            failure = cleanup;
        }
        try {
            if (resultServer != null) resultServer.close();
        } catch (Exception cleanup) {
            if (failure == null) failure = cleanup;
            else failure.addSuppressed(cleanup);
        }
        try {
            PangrovaDriver.shutdownSharedClient();
        } catch (Exception cleanup) {
            if (failure == null) failure = cleanup;
            else failure.addSuppressed(cleanup);
        }
        if (failure != null) throw failure;
    }

    @Test
    @DisplayName("DBeaver pattern: connect → getMetaData → getCatalogs → getSchemas → getTables → getColumns → close")
    void dbeaverMetadataDiscoveryPattern() throws Exception {
        try (var peer = new NativeMetadataProtocolPeer();
             Connection conn = DriverManager.getConnection("jdbc:pangrova://localhost:" + peer.port())) {
            assertThat(conn).isNotNull();
            assertThat(conn.isClosed()).isFalse();

            DatabaseMetaData metaData = conn.getMetaData();
            assertThat(metaData).isNotNull();
            assertThat(metaData.getDatabaseProductName()).isEqualTo("Pangrova");
            assertThat(metaData.getDatabaseProductVersion()).isEqualTo("7.23.4-SNAPSHOT");
            assertThat(metaData.getDatabaseMajorVersion()).isEqualTo(7);
            assertThat(metaData.getDatabaseMinorVersion()).isEqualTo(23);
            assertThat(conn.unwrap(PangrovaConnection.class).serverInfo().apiVersion()).isEqualTo(3);
            assertThat(metaData.getDriverName()).isEqualTo("Pangrova JDBC Driver");
            assertThat(metaData.getURL()).contains("localhost:" + peer.port());

            conn.setCatalog("local_default");
            conn.setSchema("other_default");

            // Explicit metadata arguments do not inherit stateless query defaults.
            // getCatalogs — DBeaver calls this first to populate the catalog tree
            try (ResultSet catalogs = metaData.getCatalogs()) {
                assertThat(catalogs).isNotNull();
                assertThat(catalogs.next()).isTrue();
                assertThat(catalogs.getString("TABLE_CAT")).isEqualTo("lakehouse");
            }

            // getSchemas — DBeaver expands a catalog node
            try (ResultSet schemas = metaData.getSchemas("lakehouse", null)) {
                assertThat(schemas).isNotNull();
                assertThat(schemas.next()).isTrue();
                assertThat(schemas.getString("TABLE_SCHEM")).isEqualTo("empty");
                assertThat(schemas.next()).isTrue();
                assertThat(schemas.getString("TABLE_SCHEM")).isEqualTo("public");
                assertThat(schemas.next()).isFalse();
            }

            // getTables — DBeaver expands a schema node
            try (ResultSet tables = metaData.getTables("lakehouse", "public", "%", null)) {
                assertThat(tables).isNotNull();
                assertThat(tables.next()).isTrue();
                assertThat(tables.getString("TABLE_SCHEM")).isEqualTo("public");
                assertThat(tables.getString("TABLE_NAME")).isEqualTo("orders");
            }

            // getColumns — DBeaver inspects a table
            try (ResultSet columns = metaData.getColumns("lakehouse", "public", "orders", null)) {
                assertThat(columns).isNotNull();
                assertThat(columns.next()).isTrue();
                assertThat(columns.getString("COLUMN_NAME")).isEqualTo("order_id");
                assertThat(columns.getInt("DATA_TYPE")).isEqualTo(java.sql.Types.BIGINT);
                assertThat(columns.getInt("ORDINAL_POSITION")).isEqualTo(1);
            }
            peer.assertSequentialDrain();
        }
    }

    @Test
    @DisplayName("IntelliJ pattern: connect → prepareStatement → setParameters → executeQuery → iterate ResultSet → close")
    void intellijPreparedStatementPattern() throws Exception {
        AtomicReference<String> capturedSql = new AtomicReference<>();
        AtomicReference<SubmitQueryRequest> capturedRequest = new AtomicReference<>();

        startOrdersResultServer();
        registerSubmitEndpoint(capturedSql, "FINISHED", capturedRequest::set);
        httpServer.start();

        try (Connection conn = DriverManager.getConnection("jdbc:pangrova://127.0.0.1:" + httpPort)) {
            conn.setCatalog("warehouse");
            conn.setSchema("orders_schema");
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT order_id, customer_name, amount FROM orders WHERE amount > ? AND customer_name = ?")) {
                assertThat(ps).isNotNull();

                ps.setDouble(1, 100.0);
                ps.setString(2, "Alice");

                try (ResultSet rs = ps.executeQuery()) {
                    assertThat(rs).isNotNull();
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getInt("order_id")).isEqualTo(1);
                    assertThat(rs.getString("customer_name")).isEqualTo("Alice");
                    assertThat(rs.getInt("amount")).isEqualTo(250);

                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getInt("order_id")).isEqualTo(2);
                    assertThat(rs.getString("customer_name")).isEqualTo("Bob");
                    assertThat(rs.getInt("amount")).isEqualTo(175);
                    assertThat(rs.next()).isFalse();
                }
            }

            // Verify the SQL was sent with inlined parameters
            assertThat(capturedSql.get())
                    .isEqualTo("SELECT order_id, customer_name, amount FROM orders WHERE amount > 100.0 AND customer_name = 'Alice'");
            assertThat(capturedRequest.get().sqlSession()).isNull();
            assertThat(capturedRequest.get().sessionProperties())
                    .isEqualTo(Map.of("catalog", "warehouse", "schema", "orders_schema"));
        }
    }

    @Test
    @DisplayName("Connection lifecycle: isValid → getAutoCommit → setReadOnly → close → isClosed")
    void connectionLifecyclePattern() throws Exception {
        startCatalogResultServer();
        registerSubmitEndpoint(new AtomicReference<>());
        httpServer.start();

        try (Connection conn = DriverManager.getConnection("jdbc:pangrova://127.0.0.1:" + httpPort)) {
            assertThat(conn.isValid(5)).isTrue();
            assertThat(conn.getAutoCommit()).isTrue();
            conn.setReadOnly(true);
            assertThat(conn.isReadOnly()).isTrue();
            conn.close();
            assertThat(conn.isClosed()).isTrue();
        }
    }

    @Test
    @DisplayName("PreparedStatement parameter clearing and reuse")
    void preparedStatementReusePattern() throws Exception {
        AtomicReference<String> capturedSql = new AtomicReference<>();

        startOrdersResultServer();
        registerSubmitEndpoint(capturedSql);
        httpServer.start();

        try (Connection conn = DriverManager.getConnection("jdbc:pangrova://127.0.0.1:" + httpPort);
             PreparedStatement ps = conn.prepareStatement("SELECT * FROM orders WHERE id = ?")) {

            ps.setInt(1, 42);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
            }
            assertThat(capturedSql.get()).isEqualTo("SELECT * FROM orders WHERE id = 42");

            ps.clearParameters();
            ps.setInt(1, 99);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
            }
            assertThat(capturedSql.get()).isEqualTo("SELECT * FROM orders WHERE id = 99");
        }
    }

    @Test
    void emptySelectReturnsAnEmptyResultSetRatherThanNoResult() throws Exception {
        resultServer = new TestResultEndpoint(
                List.of(new TestResultEndpoint.Column("value", ResultScalarType.INTEGER)), List.of());
        registerSubmitEndpoint(new AtomicReference<>());
        httpServer.start();

        try (var conn = DriverManager.getConnection("jdbc:pangrova://127.0.0.1:" + httpPort);
             var statement = conn.createStatement();
             var result = statement.executeQuery("SELECT 1 WHERE false")) {
            assertThat(result.getMetaData().getColumnCount()).isEqualTo(1);
            assertThat(result.next()).isFalse();
        }
    }

    @Test
    void genericExecuteFollowsServerStreamForCommentedDdlBeforeTerminal() throws Exception {
        startOrdersResultServer();
        var consumed = new AtomicBoolean();
        var statusReads = new AtomicInteger();
        var cancels = new AtomicInteger();
        var statusTarget = new AtomicReference<String>();
        httpServer.createContext("/v1/query/submit", exchange -> sendJsonResponse(exchange, 200, """
                {"query_id":"q-ddl-stream","state":"QUEUED","result_disposition":"PENDING"}
                """));
        httpServer.createContext("/v1/query/q-ddl-stream/state", exchange -> {
            statusReads.incrementAndGet();
            statusTarget.set(exchange.getRequestURI().getQuery());
            sendJsonResponse(exchange, 200, """
                    {"query_id":"q-ddl-stream","state":"%s","version":%d,"drained":false,
                     "result_disposition":"STREAM","result_endpoint":{"host":"127.0.0.1",
                     "port":%d,"ticket":"%s","protocol":"grpc"}}
                    """.formatted(consumed.get() ? "FINISHED" : "RUNNING", consumed.get() ? 2 : 1,
                    resultServer.endpoint().port(), resultServer.endpoint().ticket()));
        });
        httpServer.createContext("/v1/query/q-ddl-stream/cancel", exchange -> {
            cancels.incrementAndGet();
            sendJsonResponse(exchange, 202,
                    "{\"query_id\":\"q-ddl-stream\",\"outcome\":\"CANCEL_ACCEPTED\",\"cancelled\":true}");
        });
        httpServer.start();

        try (var conn = DriverManager.getConnection("jdbc:pangrova://127.0.0.1:" + httpPort);
             var statement = conn.createStatement()) {
            statement.setQueryTimeout(3);
            assertThat(statement.execute("/* index statement */ CREATE INDEX idx ON t (id)")).isTrue();
            assertThat(statement.getUpdateCount()).isEqualTo(-1);
            assertThat(statusReads).hasValue(1);
            assertThat(statusTarget.get()).contains("until=RESULT_OR_TERMINAL");
            try (var result = statement.getResultSet()) {
                assertThat(result).isNotNull();
                assertThat(result.getStatement()).isSameAs(statement);
                assertThat(result.next()).isTrue();
                assertThat(result.getInt(1)).isEqualTo(1);
                assertThat(result.next()).isTrue();
                assertThat(result.getInt(1)).isEqualTo(2);
                consumed.set(true);
                assertThat(result.next()).isFalse();
                assertThat(statusReads).hasValue(2);
                assertThat(statusTarget.get()).contains("until=TERMINAL");
            }
        }
        assertThat(cancels).hasValue(0);
    }

    @Test
    void executeQueryClearsPreviousUpdateCountWhenReturningRows() throws Exception {
        startOrdersResultServer();
        var submissions = new AtomicInteger();
        httpServer.createContext("/v1/query/submit", exchange -> {
            if (submissions.getAndIncrement() == 0) {
                sendJsonResponse(exchange, 200, """
                        {"query_id":"q-update","state":"FINISHED","result_disposition":"NONE"}
                        """);
            } else {
                sendJsonResponse(exchange, 200, """
                        {"query_id":"q-rows","state":"FINISHED","result_disposition":"STREAM",
                         "result_endpoint":{"host":"127.0.0.1","port":%d,"ticket":"%s","protocol":"grpc"}}
                        """.formatted(resultServer.endpoint().port(), resultServer.endpoint().ticket()));
            }
        });
        httpServer.createContext("/v1/query/q-update/state", exchange -> sendJsonResponse(exchange, 200, """
                {"query_id":"q-update","state":"FINISHED","result_disposition":"NONE",
                 "version":2,"drained":true,"stats":{"rows_returned":0,"affected_rows":4}}
                """));
        httpServer.start();

        try (var conn = DriverManager.getConnection("jdbc:pangrova://127.0.0.1:" + httpPort);
             var statement = conn.createStatement()) {
            assertThat(statement.executeUpdate("UPDATE t SET n = 1")).isEqualTo(4);
            assertThat(statement.getUpdateCount()).isEqualTo(4);
            try (var result = statement.executeQuery("SELECT * FROM t")) {
                assertThat(statement.getUpdateCount()).isEqualTo(-1);
                assertThat(result.next()).isTrue();
                assertThat(result.getInt(1)).isEqualTo(1);
            }
        }
    }

    @Test
    void executeUpdateRejectsStreamBeforeWaitingForTerminal() throws Exception {
        startOrdersResultServer();
        registerSubmitEndpoint(new AtomicReference<>(), "RUNNING");
        var statusReads = new AtomicInteger();
        var cancels = new AtomicInteger();
        httpServer.createContext("/v1/query/", exchange -> {
            String[] path = exchange.getRequestURI().getPath().split("/");
            if (path[4].equals("state")) {
                statusReads.incrementAndGet();
                sendJsonResponse(exchange, 200, """
                        {"query_id":"%s","state":"RUNNING","version":1,"drained":false,
                         "result_disposition":"STREAM","result_endpoint":{"host":"127.0.0.1",
                         "port":%d,"ticket":"%s","protocol":"grpc"}}
                        """.formatted(path[3], resultServer.endpoint().port(), resultServer.endpoint().ticket()));
            } else {
                cancels.incrementAndGet();
                sendJsonResponse(exchange, 202, """
                        {"query_id":"%s","outcome":"CANCEL_ACCEPTED","cancelled":true}
                        """.formatted(path[3]));
            }
        });
        httpServer.start();

        try (var conn = DriverManager.getConnection("jdbc:pangrova://127.0.0.1:" + httpPort);
             var statement = conn.createStatement()) {
            statement.setQueryTimeout(3);
            assertThatThrownBy(() -> statement.executeUpdate("CREATE INDEX idx ON t (id)"))
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("returns a result set");
            assertThat(statement.getResultSet()).isNull();
            assertThat(statement.getUpdateCount()).isEqualTo(-1);
        }
        assertThat(statusReads).hasValue(0);
        assertThat(cancels).hasValue(1);
    }

    @Test
    void flightEofChecksTerminalFailureAfterRowsHaveBeenDelivered() throws Exception {
        startOrdersResultServer();
        registerSubmitEndpoint(new AtomicReference<>(), "RUNNING");
        var terminalReads = new AtomicInteger();
        var cancels = new AtomicInteger();
        httpServer.createContext("/v1/query/", exchange -> {
            String[] path = exchange.getRequestURI().getPath().split("/");
            if (path[4].equals("state")) {
                terminalReads.incrementAndGet();
                sendJsonResponse(exchange, 200, """
                        {"query_id":"%s","state":"FAILED","version":1,"drained":false,
                         "result_disposition":"STREAM",
                         "result_endpoint":{"host":"127.0.0.1","port":%d,
                                            "ticket":"%s","protocol":"grpc"},
                         "error":{"error_code":"OUTPUT_FAILED","message":"Late output failure"}}
                        """.formatted(path[3], resultServer.endpoint().port(), resultServer.endpoint().ticket()));
            } else {
                cancels.incrementAndGet();
                sendJsonResponse(exchange, 200, """
                        {"query_id":"%s","outcome":"ALREADY_TERMINAL","cancelled":false}
                        """.formatted(path[3]));
            }
        });
        httpServer.start();

        try (var conn = DriverManager.getConnection("jdbc:pangrova://127.0.0.1:" + httpPort);
             var statement = conn.createStatement();
             var result = statement.executeQuery("SELECT * FROM orders")) {
            assertThat(result.getMetaData().getColumnCount()).isEqualTo(3);
            assertThat(result.next()).isTrue();
            assertThat(result.getInt(1)).isEqualTo(1);
            assertThat(result.next()).isTrue();
            assertThat(result.getInt(1)).isEqualTo(2);
            assertThat(terminalReads).hasValue(0);
            assertThatThrownBy(result::next).isInstanceOf(SQLException.class).hasMessageContaining("OUTPUT_FAILED");
            assertThat(result.isClosed()).isTrue();
            assertThat(terminalReads).hasValue(1);
            assertThat(cancels).hasValue(1);
        }
    }

    @Test
    void closingPartialResultCancelsOnlyItsQueryAndStatementCanExecuteAgain() throws Exception {
        startOrdersResultServer();
        registerSubmitEndpoint(new AtomicReference<>(), "RUNNING");
        var cancels = new java.util.concurrent.CopyOnWriteArrayList<String>();
        httpServer.createContext("/v1/query/", exchange -> {
            String[] path = exchange.getRequestURI().getPath().split("/");
            assertThat(path[4]).isEqualTo("cancel");
            cancels.add(path[3]);
            sendJsonResponse(exchange, 202, """
                    {"query_id":"%s","outcome":"CANCEL_ACCEPTED","cancelled":true}
                    """.formatted(path[3]));
        });
        httpServer.start();

        try (var conn = DriverManager.getConnection("jdbc:pangrova://127.0.0.1:" + httpPort);
             var statement = conn.createStatement()) {
            for (int execution = 0; execution < 2; execution++) {
                try (var result = statement.executeQuery("SELECT * FROM orders")) {
                    assertThat(result.next()).isTrue();
                    assertThat(result.getInt(1)).isEqualTo(1);
                    assertThat(cancels).hasSize(execution);
                }
                assertThat(cancels).hasSize(execution + 1);
            }
        }
        assertThat(cancels).hasSize(2).doesNotHaveDuplicates();
    }

    @Test
    @DisplayName("DatabaseMetaData capability reporting for BI tool compatibility")
    void metadataCapabilityReporting() throws Exception {
        startCatalogResultServer();
        registerSubmitEndpoint(new AtomicReference<>());
        httpServer.start();

        try (Connection conn = DriverManager.getConnection("jdbc:pangrova://127.0.0.1:" + httpPort)) {
            DatabaseMetaData meta = conn.getMetaData();

            assertThat(meta.supportsGroupBy()).isTrue();
            assertThat(meta.supportsOuterJoins()).isTrue();
            assertThat(meta.supportsSubqueriesInExists()).isTrue();
            assertThat(meta.supportsCorrelatedSubqueries()).isTrue();
            assertThat(meta.supportsUnionAll()).isTrue();
            assertThat(meta.getIdentifierQuoteString()).isEqualTo("\"");
            assertThat(meta.getCatalogSeparator()).isEqualTo(".");
            assertThat(meta.supportsTransactions()).isFalse();
            assertThat(meta.isReadOnly()).isTrue();
        }
    }

    @Test
    void preparedWritesAndGenericExecutionShareReceiptResultKindAndExactSelection() throws Exception {
        startOrdersResultServer();
        var captured = new CopyOnWriteArrayList<SubmitQueryRequest>();
        var keys = new CopyOnWriteArrayList<String>();
        httpServer.createContext("/v1/query/submit", exchange -> {
            var request = JsonMapperFactory.create().readValue(exchange.getRequestBody(), SubmitQueryRequest.class);
            captured.add(request);
            keys.add(exchange.getRequestHeaders().getFirst("Idempotency-Key"));
            String queryId = UUID.randomUUID().toString();
            if (request.query().startsWith("UPDATE")) {
                sendJsonResponse(exchange, 200, """
                        {"query_id":"%s","state":"FINISHED","result_disposition":"NONE"}
                        """.formatted(queryId));
            } else {
                sendJsonResponse(exchange, 200, """
                        {"query_id":"%s","state":"FINISHED","result_disposition":"STREAM",
                         "result_endpoint":{"host":"127.0.0.1","port":%d,"ticket":"%s","protocol":"grpc"}}
                        """.formatted(queryId, resultServer.endpoint().port(), resultServer.endpoint().ticket()));
            }
        });
        httpServer.createContext("/v1/query/", exchange -> sendJsonResponse(exchange, 200, """
                {"query_id":"%s","state":"FINISHED","result_disposition":"NONE",
                 "version":2,"drained":true,"stats":{"rows_returned":0,"affected_rows":4}}
                """.formatted(exchange.getRequestURI().getPath().split("/")[3])));
        httpServer.start();

        var selection = new SqlSessionSelection(UUID.randomUUID(), 7);
        try (var connection = DriverManager.getConnection("jdbc:pangrova://127.0.0.1:" + httpPort + "/warehouse");
             var prepared = connection.prepareStatement("UPDATE orders SET amount = ? WHERE customer_name = ?")) {
            connection.setSchema("sales");
            var vendor = prepared.unwrap(PangrovaPreparedStatement.class);
            prepared.setInt(1, 200);
            assertThatThrownBy(prepared::executeUpdate).isInstanceOf(SQLException.class)
                    .hasMessageContaining("Parameter 2 not set");
            assertThat(captured).isEmpty();
            assertThat(vendor.lastAcceptedSubmission()).isEmpty();

            prepared.setString(2, "Alice's order");
            assertThat(prepared.executeUpdate()).isEqualTo(4);
            assertThat(prepared.getUpdateCount()).isEqualTo(4);
            assertThat(prepared.getResultSet()).isNull();
            assertThat(vendor.lastAcceptedSubmission()).isPresent();
            assertThat(prepared.getMoreResults()).isFalse();
            assertThat(prepared.getUpdateCount()).isEqualTo(-1);

            prepared.setInt(1, 300);
            assertThat(prepared.execute()).isFalse();
            assertThat(prepared.getUpdateCount()).isEqualTo(4);
            assertThat(vendor.executeSessionUpdate(selection, Map.of("schema", "explicit"), "selected-write"))
                    .isEqualTo(4);
            assertThat(vendor.executeSession(selection, Map.of("timezone", "UTC"), "selected-generic"))
                    .isFalse();
            assertThat(prepared.getUpdateCount()).isEqualTo(4);

            prepared.clearParameters();
            prepared.setInt(1, 500);
            assertThatThrownBy(prepared::execute).isInstanceOf(SQLException.class)
                    .hasMessageContaining("Parameter 2 not set");
            assertThat(captured).hasSize(4);
            prepared.close();
            assertThatThrownBy(prepared::executeUpdate).isInstanceOf(SQLException.class);
            assertThat(captured).hasSize(4);

            try (var read = connection.prepareStatement("SELECT * FROM orders WHERE amount > ?")) {
                read.setInt(1, 100);
                assertThat(read.execute()).isTrue();
                assertThat(read.getUpdateCount()).isEqualTo(-1);
                var rows = read.getResultSet();
                assertThat(rows.getStatement()).isSameAs(read);
                assertThat(rows.next()).isTrue();
                while (rows.next()) {
                    assertThat(rows.getInt(1)).isPositive();
                }
                assertThat(read.getMoreResults()).isFalse();
                assertThat(rows.isClosed()).isTrue();
                assertThat(read.getResultSet()).isNull();

                var selectedRead = read.unwrap(PangrovaPreparedStatement.class);
                assertThat(selectedRead.executeSession(selection, Map.of("schema", "read_explicit"), "selected-read"))
                        .isTrue();
                try (var selectedRows = read.getResultSet()) {
                    assertThat(selectedRows.getStatement()).isSameAs(read);
                    while (selectedRows.next()) {
                        assertThat(selectedRows.getInt(1)).isPositive();
                    }
                }
            }
        }
        assertThat(captured).hasSize(6);
        assertThat(captured.get(0).query())
                .isEqualTo("UPDATE orders SET amount = 200 WHERE customer_name = 'Alice''s order'");
        assertThat(captured.get(1).query()).contains("amount = 300");
        assertThat(captured.get(0).sessionProperties())
                .isEqualTo(Map.of("catalog", "warehouse", "schema", "sales"));
        assertThat(captured.get(0).sqlSession()).isNull();
        assertThat(captured.get(1).sqlSession()).isNull();
        assertThat(captured.get(2).sqlSession()).isEqualTo(selection);
        assertThat(captured.get(2).sessionProperties()).isEqualTo(Map.of("schema", "explicit"));
        assertThat(keys.get(2)).isEqualTo("selected-write");
        assertThat(captured.get(3).sqlSession()).isEqualTo(selection);
        assertThat(captured.get(3).sessionProperties()).isEqualTo(Map.of("timezone", "UTC"));
        assertThat(keys.get(3)).isEqualTo("selected-generic");
        assertThat(captured.get(4).sqlSession()).isNull();
        assertThat(captured.get(4).sessionProperties())
                .isEqualTo(Map.of("catalog", "warehouse", "schema", "sales"));
        assertThat(captured.get(5).sqlSession()).isEqualTo(selection);
        assertThat(captured.get(5).sessionProperties()).isEqualTo(Map.of("schema", "read_explicit"));
        assertThat(keys.get(5)).isEqualTo("selected-read");
    }

    @Test
    void preparedGenericMoreResultsClosesPartialStreamAndCancelsOnlyItsQuery() throws Exception {
        startOrdersResultServer();
        registerSubmitEndpoint(new AtomicReference<>(), "RUNNING");
        var cancels = new CopyOnWriteArrayList<String>();
        httpServer.createContext("/v1/query/", exchange -> {
            String[] path = exchange.getRequestURI().getPath().split("/");
            assertThat(path[4]).isEqualTo("cancel");
            cancels.add(path[3]);
            sendJsonResponse(exchange, 202, """
                    {"query_id":"%s","outcome":"CANCEL_ACCEPTED","cancelled":true}
                    """.formatted(path[3]));
        });
        httpServer.start();
        try (var connection = DriverManager.getConnection("jdbc:pangrova://127.0.0.1:" + httpPort);
             var prepared = connection.prepareStatement("SELECT * FROM orders WHERE amount > ?")) {
            var vendor = prepared.unwrap(PangrovaPreparedStatement.class);
            for (int execution = 0; execution < 2; execution++) {
                prepared.setInt(1, 100 + execution);
                assertThat(prepared.execute()).isTrue();
                var accepted = vendor.lastAcceptedSubmission().orElseThrow();
                var rows = prepared.getResultSet();
                assertThat(rows.next()).isTrue();
                assertThat(rows.getStatement()).isSameAs(prepared);
                assertThat(prepared.getMoreResults()).isFalse();
                assertThat(rows.isClosed()).isTrue();
                assertThat(cancels.get(execution)).isEqualTo(accepted.queryId());
                assertThat(prepared.getUpdateCount()).isEqualTo(-1);
            }
        }
        assertThat(cancels).hasSize(2).doesNotHaveDuplicates();
    }

    @Test
    void statelessCatalogAndSchemaDefaultsAreConnectionLocalAndFrozenAtSubmission() throws Exception {
        var captured = new CopyOnWriteArrayList<SubmitQueryRequest>();
        var submitted = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        httpServer.createContext("/v1/query/submit", exchange -> {
            var request = JsonMapperFactory.create().readValue(exchange.getRequestBody(), SubmitQueryRequest.class);
            captured.add(request);
            if (captured.size() == 1) {
                submitted.countDown();
                try {
                    if (!release.await(10, TimeUnit.SECONDS)) throw new IOException("Submission fixture timed out");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Submission fixture interrupted", interrupted);
                }
            }
            sendJsonResponse(exchange, 200, """
                    {"query_id":"%s","state":"FINISHED","result_disposition":"NONE"}
                    """.formatted(UUID.randomUUID()));
        });
        httpServer.createContext("/v1/query/", exchange -> sendJsonResponse(exchange, 200, """
                {"query_id":"%s","state":"FINISHED","result_disposition":"NONE",
                 "version":2,"drained":true,"stats":{"rows_returned":0,"affected_rows":4}}
                """.formatted(exchange.getRequestURI().getPath().split("/")[3])));
        httpServer.start();

        String url = "jdbc:pangrova://127.0.0.1:" + httpPort + "/initial";
        var executor = Executors.newSingleThreadExecutor();
        try (var connection = DriverManager.getConnection(url);
             var sibling = DriverManager.getConnection(url);
             var statement = connection.createStatement()) {
            assertThat(connection.getCatalog()).isEqualTo("initial");
            assertThat(connection.getSchema()).isNull();
            connection.setCatalog("warehouse");
            connection.setSchema("sales");
            var outstanding = executor.submit(() -> statement.executeUpdate("UPDATE orders SET n = 1"));
            try {
                assertThat(submitted.await(5, TimeUnit.SECONDS)).isTrue();
                connection.setCatalog("analytics");
                connection.setSchema("research");
            } finally {
                release.countDown();
            }
            assertThat(outstanding.get(10, TimeUnit.SECONDS)).isEqualTo(4);
            assertThat(connection.getCatalog()).isEqualTo("analytics");
            assertThat(connection.getSchema()).isEqualTo("research");
            assertThat(sibling.getCatalog()).isEqualTo("initial");
            assertThat(sibling.getSchema()).isNull();
            assertThat(statement.executeUpdate("UPDATE orders SET n = 2")).isEqualTo(4);
            connection.setCatalog(null);
            connection.setSchema(null);
            assertThat(connection.getCatalog()).isNull();
            assertThat(connection.getSchema()).isNull();
            assertThat(statement.executeUpdate("UPDATE orders SET n = 3")).isEqualTo(4);
            connection.close();
            assertThatThrownBy(connection::getCatalog).isInstanceOf(SQLException.class);
            assertThatThrownBy(connection::getSchema).isInstanceOf(SQLException.class);
            assertThatThrownBy(() -> connection.setCatalog("closed")).isInstanceOf(SQLException.class);
            assertThatThrownBy(() -> connection.setSchema("closed")).isInstanceOf(SQLException.class);
        } finally {
            release.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(captured).hasSize(3).allSatisfy(query -> assertThat(query.sqlSession()).isNull());
        assertThat(captured.get(0).sessionProperties())
                .isEqualTo(Map.of("catalog", "warehouse", "schema", "sales"));
        assertThat(captured.get(1).query()).isEqualTo("UPDATE orders SET n = 2");
        assertThat(captured.get(1).sessionProperties())
                .isEqualTo(Map.of("catalog", "analytics", "schema", "research"));
        assertThat(captured.get(2).sessionProperties()).isEmpty();
    }

    @Test
    void selectedSessionUsesExistingJdbcResultAndExplicitReceiptOwner() throws Exception {
        startOrdersResultServer();
        var sessionId = UUID.randomUUID();
        var assignmentId = UUID.randomUUID();
        var capture = new java.util.concurrent.CopyOnWriteArrayList<SubmitQueryRequest>();
        var keys = new java.util.concurrent.CopyOnWriteArrayList<String>();
        var opens = new AtomicInteger();
        var closes = new AtomicInteger();
        var cancels = new AtomicInteger();
        registerSelectedSessionEndpoints(sessionId, opens, closes);
        registerSelectedQueryEndpoints(assignmentId, capture, keys, cancels);
        httpServer.start();
        try (var connection = DriverManager.getConnection("jdbc:pangrova://127.0.0.1:" + httpPort + "/legacy")) {
            connection.setCatalog("local-catalog");
            connection.setSchema("local-schema");
            var vendor = connection.unwrap(PangrovaConnection.class);
            var opened = vendor.openSqlSession(new SqlSessionOpenRequest(Map.of("schema", "initial"), 300_000),
                    "jdbc-open");
            assertThat(opened.selection()).isEqualTo(new SqlSessionSelection(sessionId, 0));
            try (var statement = connection.createStatement()) {
                var selected = statement.unwrap(PangrovaStatement.class);
                assertThat(selected.executeSessionUpdate("UPDATE t SET n = 1", opened.selection(),
                        Map.of("timezone", "UTC"), "jdbc-update")).isEqualTo(4);
                assertThat(statement.getUpdateCount()).isEqualTo(4);
                assertThat(selected.lastAcceptedSubmission()).get()
                        .extracting(org.pangrova.common.client.query.SubmitQueryResponse::queryId)
                        .isEqualTo(assignmentId.toString());
                var head = vendor.getSqlSession(sessionId);
                assertThat(vendor.getSqlSessionReceipt(sessionId, assignmentId)).isEqualTo(head);
                // Ordinary statement use remains stateless. This selected read has only explicit overrides.
                try (var result = selected.executeSessionQuery("SELECT * FROM orders", head.selection(),
                        Map.of(), "jdbc-read")) {
                    assertThat(result.next()).isTrue();
                    assertThat(result.getInt(1)).isEqualTo(1);
                    assertThat(statement.getUpdateCount()).isEqualTo(-1);
                    while (result.next()) {
                        assertThat(result.getInt(1)).isPositive();
                    }
                }
                assertThat(selected.executeSession("SELECT * FROM orders", head.selection(),
                        Map.of(), "jdbc-execute")).isTrue();
                try (var result = statement.getResultSet()) {
                    assertThat(result.next()).isTrue();
                    while (result.next()) {
                        assertThat(result.getInt(1)).isPositive();
                    }
                }
                try (var result = statement.executeQuery("SELECT * FROM legacy")) {
                    assertThat(result.next()).isTrue();
                    while (result.next()) {
                        assertThat(result.getInt(1)).isPositive();
                    }
                }
            }
            try (var prepared = connection.prepareStatement("SELECT * FROM orders WHERE amount > ?")) {
                prepared.setInt(1, 100);
                var selected = prepared.unwrap(PangrovaPreparedStatement.class);
                try (var result = selected.executeSessionQuery(vendor.getSqlSession(sessionId).selection(),
                        Map.of("schema", "explicit"), "jdbc-prepared")) {
                    assertThat(result.next()).isTrue();
                    assertThat(result.getString(2)).isEqualTo("Alice");
                    while (result.next()) {
                        assertThat(result.getInt(1)).isPositive();
                    }
                    assertThat(selected.lastAcceptedSubmission()).isPresent();
                }
            }
            vendor.closeSqlSession(sessionId);
            assertThat(vendor.getSqlSessionReceipt(sessionId, assignmentId).revision()).isEqualTo(1);
        }
        assertThat(opens).hasValue(1);
        assertThat(closes).hasValue(1);
        assertThat(cancels).hasValue(0);
        assertThat(capture).hasSize(5);
        assertThat(keys.get(0)).isEqualTo("jdbc-update");
        assertThat(capture.get(0).sqlSession()).isEqualTo(new SqlSessionSelection(sessionId, 0));
        assertThat(capture.get(0).sessionProperties()).isEqualTo(Map.of("timezone", "UTC"));
        assertThat(keys.get(1)).isEqualTo("jdbc-read");
        assertThat(capture.get(1).sqlSession()).isEqualTo(new SqlSessionSelection(sessionId, 1));
        assertThat(capture.get(1).sessionProperties()).isEmpty();
        assertThat(keys.get(2)).isEqualTo("jdbc-execute");
        assertThat(capture.get(2).sqlSession()).isEqualTo(new SqlSessionSelection(sessionId, 1));
        assertThat(capture.get(3).sqlSession()).isNull();
        assertThat(capture.get(3).sessionProperties())
                .isEqualTo(Map.of("catalog", "local-catalog", "schema", "local-schema"));
        assertThat(keys.get(4)).isEqualTo("jdbc-prepared");
        assertThat(capture.get(4).query()).contains("amount > 100");
        assertThat(capture.get(4).sqlSession()).isEqualTo(new SqlSessionSelection(sessionId, 1));
        assertThat(capture.get(4).sessionProperties()).isEqualTo(Map.of("schema", "explicit"));
    }

    private void registerSelectedSessionEndpoints(UUID sessionId, AtomicInteger opens, AtomicInteger closes) {
        httpServer.createContext("/v1/sql-sessions", exchange -> {
            if ("POST".equals(exchange.getRequestMethod())) {
                opens.incrementAndGet();
                assertThat(exchange.getRequestHeaders().getFirst("Idempotency-Key")).isEqualTo("jdbc-open");
                var request = JsonMapperFactory.create().readValue(exchange.getRequestBody(), SqlSessionOpenRequest.class);
                assertThat(request.properties()).isEqualTo(Map.of("schema", "initial"));
                sendJsonResponse(exchange, 200, sessionReceipt(sessionId, 0, "initial"));
            } else if ("DELETE".equals(exchange.getRequestMethod())) {
                closes.incrementAndGet();
                assertThat(exchange.getRequestURI().getPath()).isEqualTo("/v1/sql-sessions/" + sessionId);
                exchange.sendResponseHeaders(204, -1);
                exchange.close();
            } else {
                sendJsonResponse(exchange, 200, sessionReceipt(sessionId, 1, "changed"));
            }
        });
    }

    private void registerSelectedQueryEndpoints(UUID assignmentId, List<SubmitQueryRequest> capture,
            List<String> keys, AtomicInteger cancels) {
        httpServer.createContext("/v1/query/submit", exchange -> {
            var request = JsonMapperFactory.create().readValue(exchange.getRequestBody(), SubmitQueryRequest.class);
            capture.add(request);
            keys.add(exchange.getRequestHeaders().getFirst("Idempotency-Key"));
            if (request.query().startsWith("UPDATE")) {
                sendJsonResponse(exchange, 200, """
                        {"query_id":"%s","state":"FINISHED","result_disposition":"NONE"}
                        """.formatted(assignmentId));
            } else {
                sendJsonResponse(exchange, 200, """
                        {"query_id":"q-stream-%d","state":"FINISHED","result_disposition":"STREAM",
                         "result_endpoint":{"host":"127.0.0.1","port":%d,"ticket":"%s","protocol":"grpc"}}
                        """.formatted(capture.size(), resultServer.endpoint().port(), resultServer.endpoint().ticket()));
            }
        });
        httpServer.createContext("/v1/query/" + assignmentId + "/state", exchange -> sendJsonResponse(exchange, 200,
                """
                {"query_id":"%s","state":"FINISHED","result_disposition":"NONE",
                 "version":2,"drained":true,"stats":{"rows_returned":0,"affected_rows":4}}
                """.formatted(assignmentId)));
        httpServer.createContext("/v1/query/", exchange -> {
            cancels.incrementAndGet();
            sendJsonResponse(exchange, 200, """
                    {"query_id":"%s","outcome":"ALREADY_TERMINAL","cancelled":false}
                    """.formatted(exchange.getRequestURI().getPath().split("/")[3]));
        });
    }

    private static String sessionReceipt(UUID id, long revision, String schema) {
        return """
                {"session_id":"%s","revision":%d,"properties":{"schema":"%s"},
                 "expires_at":"2026-12-01T00:00:00Z"}
                """.formatted(id, revision, schema);
    }

    // --- Test infrastructure ---

    private void startCatalogResultServer() throws Exception {
        resultServer = new TestResultEndpoint(List.of(new TestResultEndpoint.Column("TABLE_CAT", ResultScalarType.TEXT)),
                List.of(List.of(new TestResultEndpoint.TextCell("lakehouse"))));
    }

    private void startOrdersResultServer() throws Exception {
        resultServer = new TestResultEndpoint(List.of(
                new TestResultEndpoint.Column("order_id", ResultScalarType.INTEGER),
                new TestResultEndpoint.Column("customer_name", ResultScalarType.TEXT),
                new TestResultEndpoint.Column("amount", ResultScalarType.INTEGER)), List.of(
                List.of(new TestResultEndpoint.IntegerCell(1), new TestResultEndpoint.TextCell("Alice"), new TestResultEndpoint.IntegerCell(250)),
                List.of(new TestResultEndpoint.IntegerCell(2), new TestResultEndpoint.TextCell("Bob"), new TestResultEndpoint.IntegerCell(175))));
    }

    private void registerSubmitEndpoint(AtomicReference<String> capturedSql) {
        registerSubmitEndpoint(capturedSql, "FINISHED");
    }

    private void registerSubmitEndpoint(AtomicReference<String> capturedSql, String state) {
        registerSubmitEndpoint(capturedSql, state, ignored -> {});
    }

    private void registerSubmitEndpoint(AtomicReference<String> capturedSql, String state,
            java.util.function.Consumer<SubmitQueryRequest> accepted) {
        httpServer.createContext("/v1/query/submit", exchange -> {
            var request = JsonMapperFactory.create().readValue(exchange.getRequestBody(), SubmitQueryRequest.class);
            if (request.query() == null || request.query().isBlank()) {
                throw new IOException("Submission omitted the canonical query field");
            }
            capturedSql.set(request.query());
            accepted.accept(request);

            String queryId = "q-bitest-" + System.nanoTime();
            String response = """
                    {
                      "query_id": "%s",
                      "state": "%s",
                      "result_disposition": "STREAM",
                      "result_endpoint": {
                        "host": "127.0.0.1",
                        "port": %d,
                        "ticket": "%s",
                        "protocol": "grpc"
                      },
                      "column_names": []
                    }
                    """.formatted(queryId, state, resultServer.endpoint().port(), resultServer.endpoint().ticket());
            sendJsonResponse(exchange, 200, response);
        });
    }

    private static void sendJsonResponse(HttpExchange exchange, int statusCode, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(statusCode, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }

}

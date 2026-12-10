package org.pangrova.client.jdbc;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.pangrova.client.http.PangrovaRestClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLTimeoutException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.assertThatObject;

/**
 * Tests for F-COMMON-04 fix: Statement.execute()/executeUpdate() support
 * and Connection transaction method semantics.
 */
@DisplayName("F-COMMON-04: execute/executeUpdate + transaction semantics")
class PangrovaStatementExecuteAndTransactionTest {

    private HttpServer server;
    private int port;

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        port = server.getAddress().getPort();
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Nested
    @DisplayName("Statement.execute()")
    class ExecuteTests {

        @Test
        @DisplayName("execute() honors a resultless response regardless of SQL keyword")
        void executeUsesExplicitNoneDisposition() throws Exception {
            AtomicReference<String> capturedSql = new AtomicReference<>();
            registerFinishedQueryEndpoint(capturedSql, "q-exec-select");
            registerStatusWithoutStats("q-exec-select");
            AtomicInteger cancellations = registerCancelEndpoint("q-exec-select", false);
            server.start();

            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                assertThat(stmt.execute("SELECT 1")).isFalse();
                assertThat(stmt.getResultSet()).isNull();
                assertThat(stmt.getUpdateCount()).isZero();
                assertThat(capturedSql.get()).contains("SELECT 1");
            }
            assertThat(cancellations.get()).isZero();
        }

        @Test
        void executeUsesTerminalStatusWithoutReclassifyingCommentedCte() throws Exception {
            String queryId = "q-exec-cte";
            String sql = "-- comment\nWITH cte AS (SELECT 1) SELECT * FROM cte";
            AtomicReference<String> capturedSql = new AtomicReference<>();
            AtomicInteger statusReads = new AtomicInteger();
            AtomicReference<String> waitTarget = new AtomicReference<>();
            server.createContext("/v1/query/submit", exchange -> {
                capturedSql.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                sendJson(exchange, 200, """
                        {"query_id":"q-exec-cte","state":"QUEUED","result_disposition":"PENDING"}
                        """);
            });
            server.createContext("/v1/query/" + queryId + "/state", exchange -> {
                statusReads.incrementAndGet();
                waitTarget.set(exchange.getRequestURI().getQuery());
                sendJson(exchange, 200, """
                        {"query_id":"q-exec-cte","state":"FINISHED","result_disposition":"NONE",
                         "version":2,"drained":true,"stats":{"rows_returned":4}}
                        """);
            });
            AtomicInteger cancellations = registerCancelEndpoint(queryId, false);
            server.start();

            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                assertThat(stmt.execute(sql)).isFalse();
                assertThat(stmt.getResultSet()).isNull();
                assertThat(stmt.getUpdateCount()).isEqualTo(4);
                assertThat(capturedSql.get()).contains("WITH cte AS");
            }
            assertThat(statusReads).hasValue(1);
            assertThat(waitTarget.get()).contains("until=RESULT_OR_TERMINAL");
            assertThat(cancellations).hasValue(0);
        }

        @Test
        void executeQueryRejectsResultlessDisposition() throws Exception {
            registerFinishedQueryEndpoint(new AtomicReference<>(), "q-query-none");
            AtomicInteger cancellations = registerCancelEndpoint("q-query-none", false);
            server.start();
            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                assertThatThrownBy(() -> stmt.executeQuery("SELECT 1"))
                        .isInstanceOf(SQLException.class)
                        .hasMessageContaining("does not return a result set");
                assertThat(stmt.getResultSet()).isNull();
                assertThat(stmt.getUpdateCount()).isEqualTo(-1);
            }
            assertThat(cancellations).hasValue(1);
        }

        @Test
        @DisplayName("execute() returns false for INSERT and provides update count")
        void executeInsertReturnsFalse() throws Exception {
            AtomicReference<String> capturedSql = new AtomicReference<>();
            registerFinishedQueryEndpoint(capturedSql, "q-exec-insert");
            registerStatusWithStats("q-exec-insert", 5);
            server.start();

            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                boolean hasResultSet = stmt.execute("INSERT INTO t VALUES (1, 'a')");
                assertThat(hasResultSet).isFalse();
                assertThat(stmt.getResultSet()).isNull();
                assertThat(stmt.getUpdateCount()).isEqualTo(5);
                assertThat(capturedSql.get()).contains("INSERT INTO t VALUES");
            }
        }

        @Test
        @DisplayName("execute() returns false for UPDATE")
        void executeUpdateReturnsFalse() throws Exception {
            AtomicReference<String> capturedSql = new AtomicReference<>();
            registerFinishedQueryEndpoint(capturedSql, "q-exec-update");
            registerStatusWithStats("q-exec-update", 3);
            server.start();

            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                boolean hasResultSet = stmt.execute("UPDATE t SET x = 1 WHERE y = 2");
                assertThat(hasResultSet).isFalse();
                assertThat(stmt.getUpdateCount()).isEqualTo(3);
            }
        }

        @Test
        @DisplayName("execute() returns false for DELETE")
        void executeDeleteReturnsFalse() throws Exception {
            registerFinishedQueryEndpoint(new AtomicReference<>(), "q-exec-delete");
            registerStatusWithStats("q-exec-delete", 10);
            server.start();

            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                boolean hasResultSet = stmt.execute("DELETE FROM t WHERE id = 99");
                assertThat(hasResultSet).isFalse();
                assertThat(stmt.getUpdateCount()).isEqualTo(10);
            }
        }

        @Test
        @DisplayName("execute() returns false for DDL (CREATE TABLE)")
        void executeDdlReturnsFalse() throws Exception {
            registerFinishedQueryEndpoint(new AtomicReference<>(), "q-exec-ddl");
            registerStatusWithStats("q-exec-ddl", 0);
            server.start();

            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                boolean hasResultSet = stmt.execute("CREATE TABLE t (id INT)");
                assertThat(hasResultSet).isFalse();
                assertThat(stmt.getUpdateCount()).isEqualTo(0);
            }
        }

        @Test
        @DisplayName("execute() overloads delegate to execute(sql)")
        void executeOverloads() throws Exception {
            registerFinishedQueryEndpoint(new AtomicReference<>(), "q-exec-ovl");
            registerStatusWithStats("q-exec-ovl", 2);
            server.start();

            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                assertThat(stmt.execute("INSERT INTO t VALUES (1)", Statement.NO_GENERATED_KEYS)).isFalse();
            }
        }

        @Test
        @DisplayName("execute() throws on closed statement")
        void executeOnClosedStatement() throws Exception {
            server.start();
            PangrovaConnection conn = createConnection();
            Statement stmt = conn.createStatement();
            stmt.close();
            assertThatThrownBy(() -> stmt.execute("SELECT 1"))
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("closed");
        }
    }

    @Nested
    @DisplayName("Statement.executeUpdate()")
    class ExecuteUpdateTests {

        @Test
        @DisplayName("executeUpdate() returns affected row count for INSERT")
        void executeUpdateInsert() throws Exception {
            registerFinishedQueryEndpoint(new AtomicReference<>(), "q-upd-insert");
            registerStatusWithStats("q-upd-insert", 7);
            server.start();

            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                int count = stmt.executeUpdate("INSERT INTO t SELECT * FROM s");
                assertThat(count).isEqualTo(7);
                assertThat(stmt.getUpdateCount()).isEqualTo(7);
                assertThat(stmt.getResultSet()).isNull();
                assertThatObject(stmt.getWarnings()).isNull();
            }
        }

        @Test
        @DisplayName("executeUpdate() returns 0 when stats are absent")
        void executeUpdateNoStats() throws Exception {
            registerFinishedQueryEndpoint(new AtomicReference<>(), "q-upd-nostats");
            registerStatusWithoutStats("q-upd-nostats");
            server.start();

            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                int count = stmt.executeUpdate("DROP TABLE IF EXISTS t");
                assertThat(count).isEqualTo(0);
                SQLWarning first = stmt.getWarnings();
                assertThatObject(first).isNotNull();
                assertThat(first.getSQLState()).isEqualTo("01000");
                assertThat(first.getMessage()).contains("did not report an affected-row count");
                first.setNextWarning(new SQLWarning("Caller-side warning", "01000"));
                SQLWarning next = stmt.getWarnings();
                assertThatObject(next).isNotSameAs(first);
                assertThat(next.getSQLState()).isEqualTo(first.getSQLState());
                assertThat(next.getMessage()).isEqualTo(first.getMessage());
                assertThatObject(next.getNextWarning()).isNull();
                stmt.clearWarnings();
                assertThatObject(stmt.getWarnings()).isNull();
            }
        }

        /**
         * A copy-on-write rewrite publishes survivors and rebuilt rows, so its published row count is not an
         * affected count. The driver still has to answer with an int, and it says so in a warning rather than
         * letting a caller read zero as "nothing changed".
         */
        @Test
        @DisplayName("a rewrite publishes rows without an affected count")
        void executeUpdateReportsRewriteRowsWithoutAnAffectedCount() throws Exception {
            registerFinishedQueryEndpoint(new AtomicReference<>(), "q-upd-rewrite");
            registerStatusWithCommit("q-upd-rewrite", 64L, null);
            server.start();

            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                assertThat(stmt.executeUpdate("DELETE FROM t WHERE id < 10")).isZero();
                SQLWarning warning = stmt.getWarnings();
                assertThatObject(warning).isNotNull();
                assertThat(warning.getMessage()).contains("did not report an affected-row count");
            }
        }

        @Test
        @DisplayName("an affected count is read from the commit, never from delivered rows")
        void executeUpdateReadsTheAffectedCountInsteadOfDeliveredRows() throws Exception {
            registerFinishedQueryEndpoint(new AtomicReference<>(), "q-upd-affected");
            registerStatusWithCommit("q-upd-affected", 64L, 4L);
            server.start();

            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                assertThat(stmt.executeUpdate("UPDATE t SET x = 1 WHERE id < 10")).isEqualTo(4);
                assertThatObject(stmt.getWarnings()).isNull();
            }
        }

        @Test
        @DisplayName("a proven empty insert reports zero without a warning")
        void executeUpdateReportsAProvenEmptyInsert() throws Exception {
            registerFinishedQueryEndpoint(new AtomicReference<>(), "q-upd-empty");
            registerStatusWithCommit("q-upd-empty", 0L, 0L);
            server.start();

            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                assertThat(stmt.executeUpdate("INSERT INTO t SELECT * FROM s WHERE 1 = 0")).isZero();
                assertThatObject(stmt.getWarnings()).isNull();
            }
        }

        @Test
        void executeUpdatePreservesImmediateFailureDetails() throws Exception {
            String queryId = "q-upd-failed";
            AtomicInteger statusReads = new AtomicInteger();
            AtomicReference<String> waitTarget = new AtomicReference<>();
            server.createContext("/v1/query/submit", exchange -> sendJson(exchange, 200, """
                    {"query_id":"q-upd-failed","state":"FAILED","result_disposition":"NONE"}
                    """));
            server.createContext("/v1/query/" + queryId + "/state", exchange -> {
                statusReads.incrementAndGet();
                waitTarget.set(exchange.getRequestURI().getQuery());
                sendJson(exchange, 200, """
                        {"query_id":"q-upd-failed","state":"FAILED","result_disposition":"NONE",
                         "version":2,"drained":true,
                         "error":{"error_code":"TABLE_NOT_FOUND","message":"Missing table"}}
                        """);
            });
            AtomicInteger cancellations = registerCancelEndpoint(queryId, false);
            server.start();

            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                assertThatThrownBy(() -> stmt.executeUpdate("UPDATE missing SET n = 1"))
                        .isInstanceOf(SQLException.class)
                        .hasMessageContaining("TABLE_NOT_FOUND")
                        .hasMessageContaining("Missing table");
                assertThat(stmt.getUpdateCount()).isEqualTo(-1);
            }
            assertThat(statusReads).hasValue(1);
            assertThat(waitTarget.get()).contains("until=TERMINAL");
            assertThat(cancellations).hasValue(1);
        }

        @Test
        @DisplayName("executeUpdate() preserves the JDBC timeout exception")
        void executeUpdatePreservesTimeout() throws Exception {
            server.createContext("/v1/query/submit", exchange -> sendJson(exchange, 200, """
                    {"query_id":"q-upd-timeout","state":"QUEUED","result_disposition":"PENDING"}
                    """));
            AtomicInteger cancellations = registerCancelEndpoint("q-upd-timeout", true);
            server.createContext("/v1/query/q-upd-timeout/state", exchange ->
                    sendJson(exchange, 200,
                            "{\"query_id\":\"q-upd-timeout\",\"state\":\"RUNNING\","
                                    + "\"result_disposition\":\"PENDING\",\"version\":1,\"drained\":false}"));
            server.start();

            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                stmt.setQueryTimeout(1);
                assertThatThrownBy(() -> stmt.executeUpdate("INSERT INTO t VALUES (1)"))
                        .isInstanceOf(SQLTimeoutException.class)
                        .hasMessageContaining("q-upd-timeout");
            }
            assertThat(cancellations.get()).isEqualTo(1);
        }

        @Test
        @DisplayName("executeUpdate() overloads delegate correctly")
        void executeUpdateOverloads() throws Exception {
            registerFinishedQueryEndpoint(new AtomicReference<>(), "q-upd-ovl");
            registerStatusWithStats("q-upd-ovl", 1);
            server.start();

            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                assertThat(stmt.executeUpdate("INSERT INTO t VALUES (1)", Statement.NO_GENERATED_KEYS))
                        .isEqualTo(1);
            }
        }

        @Test
        @DisplayName("executeUpdate() throws on closed statement")
        void executeUpdateOnClosedStatement() throws Exception {
            server.start();
            PangrovaConnection conn = createConnection();
            Statement stmt = conn.createStatement();
            stmt.close();
            assertThatThrownBy(() -> stmt.executeUpdate("INSERT INTO t VALUES (1)"))
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("closed");
        }
    }

    @Nested
    @DisplayName("Statement.getMoreResults()")
    class GetMoreResultsTests {

        @Test
        @DisplayName("getMoreResults() returns false and clears state")
        void getMoreResultsClearsState() throws Exception {
            registerFinishedQueryEndpoint(new AtomicReference<>(), "q-more");
            registerStatusWithStats("q-more", 2);
            server.start();

            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                stmt.execute("INSERT INTO t VALUES (1)");
                assertThat(stmt.getUpdateCount()).isEqualTo(2);
                assertThatThrownBy(() -> stmt.getMoreResults(Statement.KEEP_CURRENT_RESULT))
                        .isInstanceOf(SQLFeatureNotSupportedException.class);
                assertThatThrownBy(() -> stmt.getMoreResults(-1))
                        .isInstanceOf(SQLException.class);
                assertThat(stmt.getUpdateCount()).isEqualTo(2);
                assertThat(stmt.getMoreResults(Statement.CLOSE_CURRENT_RESULT)).isFalse();
                assertThat(stmt.getUpdateCount()).isEqualTo(-1);
                assertThat(stmt.getResultSet()).isNull();
            }
        }
    }

    @Test
    void advancingResultsReportsClosureFailureAndPreservesCancellationOwner() throws Exception {
        try (var result = new org.pangrova.testing.testkit.result.TestResultEndpoint(42);
             var peer = new StatementCancellationPeer()) {
            var query = peer.query("q-close-result", result.endpoint());
            query.state.set("RUNNING");
            query.replies.add(new StatementCancellationPeer.Reply(503,
                    "{\"error_code\":\"UNAVAILABLE\",\"message\":\"Cancellation temporarily unavailable\"}"));
            var stmt = peer.statement();
            try (var rows = stmt.executeQuery("SELECT 42")) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getInt(1)).isEqualTo(42);
                assertThatThrownBy(stmt::getMoreResults).isInstanceOf(SQLException.class);
                assertThat(query.cancelRequests).hasValue(1);
                assertThat(rows.isClosed()).isTrue();
                stmt.cancel();
                assertThat(query.cancelRequests).hasValue(2);
            }
        }
    }

    @Nested
    @DisplayName("Explicit JDBC statement options")
    class StatementOptionTests {

        @Test
        void unsupportedGeneratedKeysAreRejectedBeforeSubmit() throws Exception {
            AtomicReference<String> capturedSql = new AtomicReference<>();
            registerFinishedQueryEndpoint(capturedSql, "q-no-keys");
            registerStatusWithStats("q-no-keys", 1);
            server.start();

            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement()) {
                String sql = "INSERT INTO t VALUES (1)";
                assertThatThrownBy(() -> stmt.executeUpdate(sql, Statement.RETURN_GENERATED_KEYS))
                        .isInstanceOf(SQLFeatureNotSupportedException.class);
                assertThatThrownBy(() -> stmt.execute(sql, Statement.RETURN_GENERATED_KEYS))
                        .isInstanceOf(SQLFeatureNotSupportedException.class);
                assertThatThrownBy(() -> stmt.executeUpdate(sql, new int[]{1}))
                        .isInstanceOf(SQLFeatureNotSupportedException.class);
                assertThatThrownBy(() -> stmt.executeUpdate(sql, new String[]{"id"}))
                        .isInstanceOf(SQLFeatureNotSupportedException.class);
                assertThatThrownBy(() -> stmt.execute(sql, new int[]{1}))
                        .isInstanceOf(SQLFeatureNotSupportedException.class);
                assertThatThrownBy(() -> stmt.execute(sql, new String[]{"id"}))
                        .isInstanceOf(SQLFeatureNotSupportedException.class);
                assertThatThrownBy(() -> conn.prepareStatement(sql, Statement.RETURN_GENERATED_KEYS))
                        .isInstanceOf(SQLFeatureNotSupportedException.class);
                assertThatThrownBy(() -> conn.prepareStatement(sql, new int[]{1}))
                        .isInstanceOf(SQLFeatureNotSupportedException.class);
                assertThatThrownBy(() -> conn.prepareStatement(sql, new String[]{"id"}))
                        .isInstanceOf(SQLFeatureNotSupportedException.class);
                assertThatThrownBy(() -> stmt.execute(sql, -1))
                        .isInstanceOf(SQLException.class);
                assertThat(capturedSql.get()).isNull();
                assertThat(stmt.executeUpdate(sql, Statement.NO_GENERATED_KEYS)).isEqualTo(1);
                assertThat(capturedSql.get()).contains(sql);
                try (var prepared = conn.prepareStatement(sql, Statement.NO_GENERATED_KEYS)) {
                    assertThat(prepared.executeUpdate()).isEqualTo(1);
                }
            }
        }

        @Test
        void supportedResultSetModesMatchMetadata() throws Exception {
            server.start();
            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY,
                         ResultSet.CLOSE_CURSORS_AT_COMMIT);
                 var prepared = conn.prepareStatement("SELECT 1", ResultSet.TYPE_FORWARD_ONLY,
                         ResultSet.CONCUR_READ_ONLY, ResultSet.CLOSE_CURSORS_AT_COMMIT);
                 Statement defaultMode = conn.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
                 var preparedDefault = conn.prepareStatement("SELECT 1", ResultSet.TYPE_FORWARD_ONLY,
                         ResultSet.CONCUR_READ_ONLY)) {
                for (var mode : java.util.List.of(stmt, prepared, defaultMode, preparedDefault)) {
                    assertThat(mode.getResultSetType()).isEqualTo(ResultSet.TYPE_FORWARD_ONLY);
                    assertThat(mode.getResultSetConcurrency()).isEqualTo(ResultSet.CONCUR_READ_ONLY);
                    assertThat(mode.getResultSetHoldability()).isEqualTo(ResultSet.CLOSE_CURSORS_AT_COMMIT);
                }
                conn.setHoldability(ResultSet.CLOSE_CURSORS_AT_COMMIT);
                assertThat(conn.getHoldability()).isEqualTo(ResultSet.CLOSE_CURSORS_AT_COMMIT);
                assertThat(conn.getMetaData().supportsResultSetType(ResultSet.TYPE_FORWARD_ONLY)).isTrue();
                assertThat(conn.getMetaData().supportsGetGeneratedKeys()).isFalse();
                assertThatThrownBy(() -> conn.createStatement(ResultSet.TYPE_SCROLL_INSENSITIVE,
                        ResultSet.CONCUR_READ_ONLY)).isInstanceOf(SQLFeatureNotSupportedException.class);
                assertThatThrownBy(() -> conn.prepareStatement("SELECT 1", ResultSet.TYPE_FORWARD_ONLY,
                        ResultSet.CONCUR_UPDATABLE)).isInstanceOf(SQLFeatureNotSupportedException.class);
                assertThatThrownBy(() -> conn.createStatement(ResultSet.TYPE_FORWARD_ONLY,
                        ResultSet.CONCUR_READ_ONLY, ResultSet.HOLD_CURSORS_OVER_COMMIT))
                        .isInstanceOf(SQLFeatureNotSupportedException.class);
            }
        }

        @Test
        void plainAndPreparedShareOptionValidation() throws Exception {
            server.start();
            try (PangrovaConnection conn = createConnection();
                 Statement stmt = conn.createStatement();
                 var prepared = conn.prepareStatement("SELECT 1")) {
                for (Statement option : java.util.List.of(stmt, prepared)) {
                    option.setQueryTimeout(3);
                    option.setFetchSize(128);
                    assertThatThrownBy(() -> option.setQueryTimeout(-1)).isInstanceOf(SQLException.class);
                    assertThatThrownBy(() -> option.setFetchSize(-1)).isInstanceOf(SQLException.class);
                    assertThat(option.getQueryTimeout()).isEqualTo(3);
                    assertThat(option.getFetchSize()).isEqualTo(128);
                    option.setMaxRows(0);
                    option.setMaxFieldSize(0);
                    option.setFetchDirection(ResultSet.FETCH_FORWARD);
                    assertThat(option.getMaxRows()).isZero();
                    assertThat(option.getMaxFieldSize()).isZero();
                    assertThat(option.getFetchDirection()).isEqualTo(ResultSet.FETCH_FORWARD);
                    assertThatThrownBy(() -> option.setMaxRows(10))
                            .isInstanceOf(SQLFeatureNotSupportedException.class);
                    assertThatThrownBy(() -> option.setMaxFieldSize(10))
                            .isInstanceOf(SQLFeatureNotSupportedException.class);
                    assertThatThrownBy(() -> option.setMaxRows(-1)).isInstanceOf(SQLException.class);
                    assertThatThrownBy(() -> option.setMaxFieldSize(-1)).isInstanceOf(SQLException.class);
                    assertThatThrownBy(option::closeOnCompletion).isInstanceOf(SQLFeatureNotSupportedException.class);
                    assertThat(option.isCloseOnCompletion()).isFalse();
                    assertThat(option.isClosed()).isFalse();
                }
            }
        }

        @Test
        void preparedUnknownCountWarningIsClearedByNextExecution() throws Exception {
            AtomicInteger requests = new AtomicInteger();
            server.createContext("/v1/query/submit", exchange -> {
                String id = requests.incrementAndGet() == 1 ? "q-unknown" : "q-zero";
                sendJson(exchange, 200, """
                        {"query_id":"%s","state":"FINISHED","result_disposition":"NONE"}
                        """.formatted(id));
            });
            registerStatusWithoutStats("q-unknown");
            registerStatusWithStats("q-zero", 0);
            server.start();

            try (PangrovaConnection conn = createConnection();
                 var prepared = conn.prepareStatement("UPDATE t SET n = 1")) {
                assertThat(prepared.executeUpdate()).isZero();
                SQLWarning first = prepared.getWarnings();
                assertThatObject(first).isNotNull();
                assertThat(first.getSQLState()).isEqualTo("01000");
                first.setNextWarning(new SQLWarning("Caller-side warning", "01000"));
                SQLWarning next = prepared.getWarnings();
                assertThatObject(next).isNotSameAs(first);
                assertThat(next.getMessage()).isEqualTo(first.getMessage());
                assertThatObject(next.getNextWarning()).isNull();
                assertThat(prepared.executeUpdate()).isZero();
                assertThatObject(prepared.getWarnings()).isNull();
            }
            assertThat(requests).hasValue(2);
        }
    }

    @Nested
    @DisplayName("Connection transaction semantics")
    class TransactionTests {

        @Test
        @DisplayName("getAutoCommit() returns true by default")
        void autoCommitDefault() throws Exception {
            server.start();
            try (PangrovaConnection conn = createConnection()) {
                assertThat(conn.getAutoCommit()).isTrue();
            }
        }

        @Test
        @DisplayName("setAutoCommit(true) is a no-op")
        void setAutoCommitTrueIsNoop() throws Exception {
            server.start();
            try (PangrovaConnection conn = createConnection()) {
                conn.setAutoCommit(true); // should not throw
                assertThat(conn.getAutoCommit()).isTrue();
            }
        }

        @Test
        @DisplayName("setAutoCommit(false) throws SQLFeatureNotSupportedException")
        void setAutoCommitFalseThrows() throws Exception {
            server.start();
            try (PangrovaConnection conn = createConnection()) {
                assertThatThrownBy(() -> conn.setAutoCommit(false))
                        .isInstanceOf(SQLFeatureNotSupportedException.class)
                        .hasMessageContaining("does not support explicit transactions");
            }
        }

        @Test
        @DisplayName("commit() throws SQLFeatureNotSupportedException in auto-commit mode")
        void commitThrows() throws Exception {
            server.start();
            try (PangrovaConnection conn = createConnection()) {
                assertThatThrownBy(conn::commit)
                        .isInstanceOf(SQLFeatureNotSupportedException.class)
                        .hasMessageContaining("does not support explicit transactions");
            }
        }

        @Test
        @DisplayName("rollback() throws SQLFeatureNotSupportedException")
        void rollbackThrows() throws Exception {
            server.start();
            try (PangrovaConnection conn = createConnection()) {
                assertThatThrownBy(conn::rollback)
                        .isInstanceOf(SQLFeatureNotSupportedException.class)
                        .hasMessageContaining("does not support rollback");
            }
        }

        @Test
        @DisplayName("rollback(Savepoint) throws SQLFeatureNotSupportedException")
        void rollbackWithSavepointThrows() throws Exception {
            server.start();
            try (PangrovaConnection conn = createConnection()) {
                assertThatThrownBy(() -> conn.rollback(null))
                        .isInstanceOf(SQLFeatureNotSupportedException.class);
            }
        }

        @Test
        @DisplayName("Connection.isReadOnly() defaults to false")
        void isReadOnlyDefaultFalse() throws Exception {
            server.start();
            try (PangrovaConnection conn = createConnection()) {
                assertThat(conn.isReadOnly()).isFalse();
            }
        }

        @Test
        @DisplayName("Connection.setReadOnly()/isReadOnly() roundtrips")
        void setReadOnlyRoundtrip() throws Exception {
            server.start();
            try (PangrovaConnection conn = createConnection()) {
                conn.setReadOnly(true);
                assertThat(conn.isReadOnly()).isTrue();
                conn.setReadOnly(false);
                assertThat(conn.isReadOnly()).isFalse();
            }
        }
    }

    // --- Test infrastructure ---

    private PangrovaConnection createConnection() {
        PangrovaRestClient restClient = PangrovaRestClient.builder()
                .coordinatorHost("127.0.0.1")
                .coordinatorPort(port)
                .connectTimeout(Duration.ofSeconds(2))
                .requestTimeout(Duration.ofSeconds(2))
                .build();
        return new PangrovaConnection(restClient, null);
    }

    /** Complete protocol acknowledgement; it does not assert a remote resource-drain receipt. */
    private AtomicInteger registerCancelEndpoint(String queryId, boolean accepted) {
        AtomicInteger requests = new AtomicInteger();
        server.createContext("/v1/query/" + queryId + "/cancel", exchange -> {
            requests.incrementAndGet();
            String response = "{\"query_id\":\"%s\",\"cancelled\":%s,\"outcome\":\"%s\"}"
                    .formatted(queryId, accepted, accepted ? "CANCEL_ACCEPTED" : "ALREADY_TERMINAL");
            sendJson(exchange, accepted ? 202 : 200, response);
        });
        return requests;
    }

    /**
     * Registers a /v1/query/submit endpoint that returns FINISHED immediately.
     */
    private void registerFinishedQueryEndpoint(AtomicReference<String> capturedSql, String queryId) {
        server.createContext("/v1/query/submit", exchange -> {
            String requestBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            capturedSql.set(requestBody);
            String response = """
                    {
                      "query_id": "%s",
                      "state": "FINISHED",
                      "result_disposition": "NONE",
                      "column_names": []
                    }
                    """.formatted(queryId);
            sendJson(exchange, 200, response);
        });
    }

    /**
     * Registers a status endpoint that returns FINISHED with stats showing the given row count.
     */
    private void registerStatusWithStats(String queryId, int rowCount) {
        server.createContext("/v1/query/" + queryId + "/state", exchange -> {
            String response = """
                    {
                      "query_id": "%s",
                      "state": "FINISHED",
                      "result_disposition": "NONE",
                      "version": 2,
                      "drained": false,
                      "stats": {
                        "elapsed_time_ms": 100,
                        "queued_time_ms": 10,
                        "rows_returned": 0,
                        "rows_written": %1$d,
                        "affected_rows": %1$d
                      }
                    }
                    """.formatted(queryId, rowCount);
            sendJson(exchange, 200, response);
        });
    }

    /** Publishes the commit's own evidence: rows the published files carry, and maybe an affected count. */
    private void registerStatusWithCommit(String queryId, long rowsWritten, Long affectedRows) {
        server.createContext("/v1/query/" + queryId + "/state", exchange -> {
            String response = """
                    {
                      "query_id": "%s",
                      "state": "FINISHED",
                      "result_disposition": "NONE",
                      "version": 2,
                      "drained": false,
                      "stats": {
                        "elapsed_time_ms": 100,
                        "rows_written": %d,
                        "affected_rows": %s
                      }
                    }
                    """.formatted(queryId, rowsWritten, affectedRows == null ? "null" : affectedRows.toString());
            sendJson(exchange, 200, response);
        });
    }

    /**
     * Registers a status endpoint that returns FINISHED without stats.
     */
    private void registerStatusWithoutStats(String queryId) {
        server.createContext("/v1/query/" + queryId + "/state", exchange -> {
            String response = """
                    {
                      "query_id": "%s",
                      "state": "FINISHED",
                      "result_disposition": "NONE",
                      "version": 2,
                      "drained": false
                    }
                    """.formatted(queryId);
            sendJson(exchange, 200, response);
        });
    }

    private static void sendJson(HttpExchange exchange, int statusCode, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(statusCode, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }
}

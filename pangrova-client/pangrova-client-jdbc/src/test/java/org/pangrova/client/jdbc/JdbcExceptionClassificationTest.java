package org.pangrova.client.jdbc;

import org.pangrova.common.client.exception.PangrovaConnectionException;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.jdbc.exception.PangrovaSQLException;
import org.pangrova.client.jdbc.exception.PangrovaSQLTimeoutException;
import org.pangrova.client.jdbc.exception.QueryCancelledException;
import org.pangrova.common.client.exception.PangrovaServerException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies that JDBC Statement maps classified client exceptions
 * to appropriate SQL states in SQLException.
 *
 * <p><b>Validates: Requirements 1.57, 2.57</b>
 */
@DisplayName("JDBC exception classification")
class JdbcExceptionClassificationTest {

    @Test
    @DisplayName("Connection refused maps to SQLException with SQL state 08001")
    void connectionRefusedMapsTo08001() {
        PangrovaStatement stmt = createStatement("127.0.0.1", 1);

        assertThatThrownBy(() -> stmt.executeQuery("SELECT 1"))
                .isInstanceOf(SQLException.class)
                .satisfies(ex -> {
                    SQLException sqlEx = (SQLException) ex;
                    assertThat(sqlEx.getSQLState()).isEqualTo("08001");
                    assertThat(sqlEx.getCause()).isInstanceOf(PangrovaConnectionException.class);
                    PangrovaConnectionException connEx = (PangrovaConnectionException) sqlEx.getCause();
                    assertThat(connEx.errorCode()).isNotNull();
                    assertThat(connEx.getCause()).isNotNull();
                });
    }

    @Test
    @DisplayName("Server error (HTTP 500) maps to SQLException with SQL state HY000")
    void serverErrorMapsToHY000() throws Exception {
        com.sun.net.httpserver.HttpServer server =
                com.sun.net.httpserver.HttpServer.create(
                        new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/query/submit", exchange -> {
            String body = "{\"error_code\":\"INTERNAL_ERROR\",\"message\":\"oom\"}";
            byte[] bytes = body.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(500, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        int port = server.getAddress().getPort();

        try {
            PangrovaStatement stmt = createStatement("127.0.0.1", port);

            assertThatThrownBy(() -> stmt.executeQuery("SELECT 1"))
                    .isInstanceOf(SQLException.class)
                    .satisfies(ex -> {
                        SQLException sqlEx = (SQLException) ex;
                        assertThat(sqlEx.getSQLState()).isEqualTo("HY000");
                        assertThat(sqlEx.getCause()).isInstanceOf(PangrovaServerException.class);
                        // The reported code is data, not only message text a caller must parse.
                        assertThat((Throwable) sqlEx).isInstanceOf(PangrovaSQLException.class);
                        assertThat(((PangrovaSQLException) sqlEx).errorCode())
                                .isEqualTo("INTERNAL_ERROR");
                    });
        } finally {
            server.stop(0);
        }
    }

    @Test
    @DisplayName("Protocol error (malformed JSON) maps to SQLException with SQL state 08P01")
    void protocolErrorMapsTo08P01() throws Exception {
        com.sun.net.httpserver.HttpServer server =
                com.sun.net.httpserver.HttpServer.create(
                        new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/query/submit", exchange -> {
            byte[] bytes = "not-json".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        int port = server.getAddress().getPort();

        try {
            PangrovaStatement stmt = createStatement("127.0.0.1", port);

            assertThatThrownBy(() -> stmt.executeQuery("SELECT 1"))
                    .isInstanceOf(SQLException.class)
                    .satisfies(ex -> {
                        SQLException sqlEx = (SQLException) ex;
                        assertThat(sqlEx.getSQLState()).isEqualTo("08P01");
                        assertThat(sqlEx.getCause()).isInstanceOf(PangrovaProtocolException.class);
                    });
        } finally {
            server.stop(0);
        }
    }

    @Test
    void invalidBlobWindowPreservesProtocolStateAndCode() {
        var cause = new PangrovaProtocolException("INVALID_BLOB_WINDOW", "Invalid Blob window", -1);
        Throwable translated = JdbcExceptions.toSqlException(cause);
        assertThat(translated).isInstanceOfSatisfying(PangrovaSQLException.class, error -> {
            assertThat(error.getSQLState()).isEqualTo("08P01");
            assertThat(error.errorCode()).isEqualTo("INVALID_BLOB_WINDOW");
            assertThat(error.getCause()).isSameAs(cause);
        });
    }

    /**
     * An owner projection always reports its live version and drain evidence, so a status that
     * claims durable retirement on the live route is a wire defect rather than a result state.
     * The retired outcome is only admissible on the receipt-recovery route, where the waiter
     * turns it into {@code RESULT_UNAVAILABLE}; that classification is asserted there.
     */
    @Test
    @DisplayName("A live status that carries recovered evidence is refused as a protocol defect")
    void liveStatusRejectsRecoveredEvidence() throws Exception {
        com.sun.net.httpserver.HttpServer server = startServer("q-gone", """
                {"query_id":"q-gone","state":"FINISHED","drained":true,
                 "result_disposition":"UNAVAILABLE"}
                """);
        try {
            PangrovaStatement stmt = createStatement("127.0.0.1", server.getAddress().getPort());
            assertThatThrownBy(() -> stmt.executeQuery("SELECT 1"))
                    .isInstanceOf(PangrovaSQLException.class)
                    .satisfies(ex -> {
                        PangrovaSQLException failure = (PangrovaSQLException) ex;
                        assertThat(failure.getSQLState()).isEqualTo("08P01");
                        assertThat(failure.errorCode()).isEqualTo("INVALID_QUERY_STATUS_RESPONSE");
                    });
        } finally {
            server.stop(0);
        }
    }

    /** A confirmed cancellation and a driver-detected deadline must be distinguishable as data. */
    @Test
    @DisplayName("A confirmed cancellation reports SQL state HY008 with the cancellation code")
    void confirmedCancellationReportsCancelledFamily() throws Exception {
        com.sun.net.httpserver.HttpServer server = startServer("q-killed", """
                {"query_id":"q-killed","state":"CANCELLED","version":2,"drained":true,
                 "result_disposition":"NONE"}
                """);
        try {
            PangrovaStatement stmt = createStatement("127.0.0.1", server.getAddress().getPort());
            assertThatThrownBy(() -> stmt.executeQuery("SELECT 1"))
                    .isInstanceOf(QueryCancelledException.class)
                    .satisfies(ex -> {
                        QueryCancelledException failure = (QueryCancelledException) ex;
                        assertThat(failure.getSQLState()).isEqualTo("HY008");
                        assertThat(failure.errorCode()).isEqualTo("QUERY_CANCELLED");
                    });
        } finally {
            server.stop(0);
        }
    }

    /**
     * {@code java.sql} requires a driver-enforced timeout to surface as {@code SQLTimeoutException};
     * the code lets a caller tell the observation deadline apart from a cancelled or failed query.
     */
    @Test
    @DisplayName("A driver query timeout raises SQLTimeoutException with SQL state HYT00")
    void driverTimeoutReportsTimeoutFamily() throws Exception {
        com.sun.net.httpserver.HttpServer server = startServer("q-slow", """
                {"query_id":"q-slow","state":"RUNNING","version":1,"drained":true,
                 "result_disposition":"PENDING"}
                """);
        try {
            PangrovaStatement stmt = createStatement("127.0.0.1", server.getAddress().getPort());
            stmt.setQueryTimeout(2);
            assertThatThrownBy(() -> stmt.executeQuery("SELECT 1"))
                    .isInstanceOf(PangrovaSQLTimeoutException.class)
                    .satisfies(ex -> {
                        PangrovaSQLTimeoutException failure = (PangrovaSQLTimeoutException) ex;
                        assertThat(failure.getSQLState()).isEqualTo("HYT00");
                        assertThat(failure.errorCode()).isEqualTo("QUERY_STATUS_DEADLINE_EXCEEDED");
                    });
        } finally {
            server.stop(0);
        }
    }

    /**
     * A Coordinator domain code declares its own SQLSTATE family, so a rejected statement is not reported
     * as a general error; callers branch on the class to decide whether retrying could ever help.
     */
    @Test
    @DisplayName("A server syntax code reports SQL state 42601 rather than HY000")
    void serverSyntaxCodeReportsSyntaxFamily() throws Exception {
        com.sun.net.httpserver.HttpServer server =
                com.sun.net.httpserver.HttpServer.create(
                        new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/query/submit", exchange -> {
            String body = "{\"error_code\":\"PARSER-0001\",\"error_type\":\"syntax\",\"message\":\"bad sql\"}";
            byte[] bytes = body.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(400, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        try {
            PangrovaStatement stmt = createStatement("127.0.0.1", server.getAddress().getPort());
            assertThatThrownBy(() -> stmt.executeQuery("SELECT 1"))
                    .isInstanceOf(PangrovaSQLException.class)
                    .satisfies(ex -> {
                        PangrovaSQLException failure = (PangrovaSQLException) ex;
                        assertThat(failure.getSQLState()).isEqualTo("42601");
                        assertThat(failure.errorCode()).isEqualTo("PARSER-0001");
                    });
        } finally {
            server.stop(0);
        }
    }

    private com.sun.net.httpserver.HttpServer startServer(String queryId, String statusBody) throws Exception {
        com.sun.net.httpserver.HttpServer server =
                com.sun.net.httpserver.HttpServer.create(
                        new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/query/submit", exchange -> {
            byte[] body = ("{\"query_id\":\"" + queryId + "\",\"state\":\"RUNNING\","
                    + "\"result_disposition\":\"PENDING\"}").getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.createContext("/v1/query/" + queryId + "/state", exchange -> {
            byte[] body = statusBody.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        return server;
    }

    private PangrovaStatement createStatement(String host, int port) {
        PangrovaRestClient restClient = PangrovaRestClient.builder()
                .coordinatorHost(host)
                .coordinatorPort(port)
                .connectTimeout(Duration.ofSeconds(2))
                .requestTimeout(Duration.ofSeconds(2))
                .build();
        PangrovaConnection conn = new PangrovaConnection(restClient, null);
        return new PangrovaStatement(conn);
    }
}

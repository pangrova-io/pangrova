/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.client.jdbc;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.pangrova.client.http.PangrovaRestClient;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class JdbcArrayParameterTest {
    @Test
    void ordinaryTrainingArraysStayExactThroughHttpPreparedWrite() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var submitted = new AtomicReference<String>();
        server.createContext("/v1/query/submit", exchange -> {
            var request = new ObjectMapper().readTree(exchange.getRequestBody());
            submitted.set(request.path("query").asText());
            respond(exchange, """
                    {"query_id":"ordinary-array-write","state":"FINISHED","result_disposition":"NONE",
                     "column_names":[]}
                    """);
        });
        server.createContext("/v1/query/ordinary-array-write/state", exchange -> respond(exchange, """
                {"query_id":"ordinary-array-write","state":"FINISHED","result_disposition":"NONE",
                 "version":2,"drained":true,"stats":{"rows_returned":0,"affected_rows":1}}
                """));
        server.start();
        try (var connection = connection(server);
                var statement = (PangrovaPreparedStatement) connection.prepareStatement(
                        "INSERT INTO training VALUES (?, ?, ?, ?, ?)")) {
            Object[] labels = {"lake", null, "river "};
            var array = connection.createArrayOf("VARCHAR", labels);
            labels[0] = "changed";
            statement.setArray(1, array);
            array.free(); // The binding, not the application array, owns the frozen values.
            var ids = connection.createArrayOf("BIGINT", new Object[] {1L, null, 4294967296L});
            statement.setObject(2, ids, Types.ARRAY);
            ids.free();
            var empty = connection.createArrayOf("VARCHAR", new Object[0]);
            statement.setArray(3, empty);
            empty.free();
            Object[] nested = {new Object[] {10L, null, 20L}, null, new Object[0]};
            var episodes = connection.createArrayOf("ARRAY(BIGINT)", nested);
            assertThat(episodes.getBaseType()).isEqualTo(Types.ARRAY);
            assertThat(episodes.getBaseTypeName()).isEqualTo("ARRAY(BIGINT)");
            statement.setArray(4, episodes);
            episodes.free();
            var decimals = connection.createArrayOf("DECIMAL(10,2)", new Object[] {new BigDecimal("1.25"), null});
            assertThat(decimals.getBaseTypeName()).isEqualTo("DECIMAL(10,2)");
            statement.setArray(5, decimals);
            decimals.free();
            String expected = "INSERT INTO training VALUES (ARRAY[CAST('lake' AS VARCHAR),CAST(NULL AS VARCHAR),"
                    + "CAST('river ' AS VARCHAR)], ARRAY[CAST(1 AS BIGINT),CAST(NULL AS BIGINT),"
                    + "CAST(4294967296 AS BIGINT)], CAST(ARRAY[] AS ARRAY(VARCHAR)), "
                    + "ARRAY[ARRAY[CAST(10 AS BIGINT),CAST(NULL AS BIGINT),CAST(20 AS BIGINT)],"
                    + "CAST(NULL AS ARRAY(BIGINT)),CAST(ARRAY[] AS ARRAY(BIGINT))], "
                    + "ARRAY[CAST(1.25 AS DECIMAL(10,2)),CAST(NULL AS DECIMAL(10,2))])";
            assertThat(statement.substituteParameters()).isEqualTo(expected);
            assertThat(statement.executeUpdate()).isEqualTo(1);
            assertThat(submitted.get()).isEqualTo(expected);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void ordinaryTypedTemporalAndUuidArraysReuseCanonicalScalarLiterals() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.start();
        try (var connection = connection(server);
                var statement = (PangrovaPreparedStatement) connection.prepareStatement("SELECT ?, ?, ?, ?, ?")) {
            var days = connection.createArrayOf("DATE", new Object[] {LocalDate.of(2026, 12, 9), null});
            var times = connection.createArrayOf("TIME", new Object[] {LocalTime.of(12, 30, 0, 123_456_000)});
            var timestamps = connection.createArrayOf("TIMESTAMP",
                    new Object[] {LocalDateTime.of(2026, 12, 9, 10, 0, 0, 123_456_000)});
            var names = connection.createArrayOf("UUID", new Object[] {
                    UUID.fromString("00112233-4455-6677-8899-aabbccddeeff"), null});
            var weights = connection.createArrayOf("FLOAT", new Object[] {1.25f, null});
            statement.setArray(1, days);
            statement.setArray(2, times);
            statement.setArray(3, timestamps);
            statement.setArray(4, names);
            statement.setArray(5, weights);
            assertThat(statement.substituteParameters()).isEqualTo(
                    "SELECT ARRAY[CAST(DATE '2026-12-09' AS DATE),CAST(NULL AS DATE)], "
                    + "ARRAY[CAST(TIME '12:30:00.123456' AS TIME(6))], "
                    + "ARRAY[CAST(TIMESTAMP '2026-12-09 10:00:00.123456' AS TIMESTAMP(6))], "
                    + "ARRAY[CAST(UUID '00112233-4455-6677-8899-aabbccddeeff' AS UUID),CAST(NULL AS UUID)], "
                    + "ARRAY[CAST(1.25 AS FLOAT),CAST(NULL AS FLOAT)]");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void binaryTrainingCellsAndArraysRetainExactBytesThroughPreparedWrite() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var submitted = new AtomicReference<String>();
        server.createContext("/v1/query/submit", exchange -> {
            submitted.set(new ObjectMapper().readTree(exchange.getRequestBody()).path("query").asText());
            respond(exchange, """
                    {"query_id":"ordinary-binary-write","state":"FINISHED","result_disposition":"NONE",
                     "column_names":[]}
                    """);
        });
        server.createContext("/v1/query/ordinary-binary-write/state", exchange -> respond(exchange, """
                {"query_id":"ordinary-binary-write","state":"FINISHED","result_disposition":"NONE",
                 "version":2,"drained":true,"stats":{"rows_returned":0,"affected_rows":1}}
                """));
        server.start();
        try (var connection = connection(server);
                var statement = (PangrovaPreparedStatement) connection.prepareStatement(
                        "INSERT INTO frames VALUES (?, ?, ?, ?)")) {
            byte[] payload = {0, 1, (byte) 0xff};
            statement.setBytes(1, payload);
            payload[0] = 99;
            statement.setObject(2, new byte[0], Types.VARBINARY);
            byte[] rgb = {0, 1, (byte) 0xff};
            var frames = connection.createArrayOf("VARBINARY", new Object[] {rgb, null, new byte[0], new byte[] {15}});
            assertThat(frames.getBaseType()).isEqualTo(Types.VARBINARY);
            assertThat(frames.getBaseTypeName()).isEqualTo("VARBINARY");
            rgb[0] = 12;
            var detached = (byte[]) ((Object[]) frames.getArray())[0];
            assertThat(detached).containsExactly(0, 1, (byte) 0xff);
            detached[0] = 99;
            statement.setArray(3, frames);
            frames.free();
            statement.setBytes(4, null);
            String expected = "INSERT INTO frames VALUES (X'0001ff', X'', "
                    + "ARRAY[CAST(X'0001ff' AS VARBINARY),CAST(NULL AS VARBINARY),"
                    + "CAST(X'' AS VARBINARY),CAST(X'0f' AS VARBINARY)], NULL)";
            assertThat(statement.substituteParameters()).isEqualTo(expected);
            assertThat(statement.executeUpdate()).isEqualTo(1);
            assertThat(submitted.get()).isEqualTo(expected);
        } finally {
            server.stop(0);
        }
    }

    private static PangrovaConnection connection(HttpServer server) {
        return new PangrovaConnection(PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                .coordinatorPort(server.getAddress().getPort()).connectTimeout(Duration.ofSeconds(2))
                .requestTimeout(Duration.ofSeconds(2)).build(), null);
    }

    private static void respond(HttpExchange exchange, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, bytes.length);
        try (var output = exchange.getResponseBody()) {
            output.write(bytes);
        }
    }
}

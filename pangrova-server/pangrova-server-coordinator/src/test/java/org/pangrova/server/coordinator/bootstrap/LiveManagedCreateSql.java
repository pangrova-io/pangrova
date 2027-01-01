package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.client.query.SqlSessionRevisionResponse;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.transport.client.FlightResultFetcher;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.bearer;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.execute;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.post;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.readState;

/** Authenticated DDL and Flight reads against two separately enrolled Coordinators. */
record LiveManagedCreateSql(HttpClient client, String root, String member, String outsider) {
    private static final String FORMAT = LiveMetaQueryHost.ICEBERG_CREATE ? "Iceberg" : "Paimon";
    private static final String CREATE = LiveMetaQueryHost.GENERATED_CREATE
            ? "CREATE TABLE lake.sales.orders (id BIGINT, content VARCHAR, embedding VECTOR(384) "
                    + "GENERATED ALWAYS AS (AI_EMBED('local_all_minilm', content)) EMBEDDING MODE ASYNC)"
            : "CREATE TABLE lake.sales.orders (id BIGINT)";
    private static final String PRIMARY = "CREATE TABLE lake.sales.orders (id BIGINT, payload BIGINT, "
            + "PRIMARY KEY (id) NOT ENFORCED) WITH ('file.format'='parquet','bucket'='1')";
    private static final String DESCRIBE = "DESCRIBE TABLE lake.sales.orders";

    static String paimonFingerprint(String warehouse) {
        var statement = (org.pangrova.parser.api.ast.statement.CreateTableStatement)
                new org.pangrova.parser.syntax.AntlrSqlParser().parse(LiveMetaQueryHost.PAIMON_EVOLVE ? PRIMARY : CREATE);
        var declaration = org.pangrova.planner.metadata.TableDeclarationCompiler.compile(
                new org.pangrova.connector.api.metadata.table.SchemaTableName("sales", "orders"), statement);
        return PaimonSchema.installed(java.util.Optional.empty(), format ->
                format.initialSchema(declaration, warehouse + "/sales/orders").fingerprint());
    }

    static String declaration() {
        var statement = (org.pangrova.parser.api.ast.statement.CreateTableStatement)
                new org.pangrova.parser.syntax.AntlrSqlParser().parse(CREATE);
        var table = org.pangrova.planner.metadata.TableDeclarationCompiler.compile(
                new org.pangrova.connector.api.metadata.table.SchemaTableName("sales", "orders"), statement);
        return org.pangrova.planner.metadata.TableDeclarationCompiler.generatedDeclaration(table.properties())
                .orElseThrow().sha256();
    }

    static void verify(SignedOidcIssuer issuer, int port, boolean restart, java.nio.file.Path directory)
            throws Exception {
        var sql = new LiveManagedCreateSql(HttpClient.newHttpClient(), "http://127.0.0.1:" + port + "/v1/",
                issuer.token("pangrova", true, "lake-owner"), issuer.token("pangrova", true, "lake-owne"));
        if (!restart) {
            var sessions = URI.create(sql.root + "sql-sessions");
            var session = JsonMapperFactory.shared().readValue(execute(sql.client,
                    bearer(post(sessions, FORMAT + "-session"), sql.member), 200), SqlSessionRevisionResponse.class);
            if (LiveMetaQueryHost.GENERATED_CREATE) {
                sql.run("model", LiveEmbeddingSql.createModel(), session, null);
            }
            if (LiveMetaQueryHost.PAIMON_EVOLVE) {
                sql.run("create", PRIMARY, session, null);
                sql.run("describe-initial", DESCRIBE, session, "id,payload");
                sql.run("add", "ALTER TABLE lake.sales.orders ADD COLUMN score BIGINT", session, null);
            } else {
                sql.run("create", CREATE, session, null);
                sql.run("duplicate", CREATE, session, null);
                if (LiveMetaQueryHost.GENERATED_APPEND) {
                    String id = sql.run("append", "INSERT INTO lake.sales.orders (id, content) "
                            + "VALUES (7, 'Pangrova red apple')", session, null);
                    java.nio.file.Files.writeString(directory.resolve("generated-query"), id);
                }
                if (LiveMetaQueryHost.GENERATED_CREATE) {
                    sql.run("referenced", "DROP EMBEDDING MODEL local_all_minilm", session, null);
                }
            }
            execute(sql.client, bearer(HttpRequest.newBuilder(URI.create(sessions + "/" + session.sessionId()))
                    .DELETE(), sql.member), 204);
        }
        var suffix = restart ? "-restart" : "";
        if (LiveMetaQueryHost.PAIMON_EVOLVE) {
            sql.run("describe" + suffix, DESCRIBE, null, "id,payload,score");
            return;
        }
        sql.run("schemas" + suffix, "SHOW SCHEMAS IN lake", null, "sales");
        sql.run("tables" + suffix, "SHOW TABLES IN lake.sales", null, "orders");
    }

    private String run(String key, String statement, SqlSessionRevisionResponse session,
            String expected) throws Exception {
        var json = JsonMapperFactory.shared();
        var query = root + "query/";
        var request = HttpRequest.newBuilder(URI.create(query + "submit")).header("Idempotency-Key", FORMAT + "-" + key)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(session == null
                        ? Map.of("query", statement)
                        : Map.of("query", statement, "sql_session",
                                Map.of("session_id", session.sessionId(), "revision", session.revision())))));
        execute(client, request.copy(), 401);
        execute(client, bearer(request.copy(), outsider), 403);
        var original = bearer(request, member);
        var accepted = json.readValue(execute(client, original, 200), SubmitQueryResponse.class);
        var path = query + accepted.queryId() + "/state";
        var wait = path + "?afterVersion=0&waitMs=5000&until=RESULT_OR_TERMINAL";
        var result = await().pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(250))
                .atMost(Duration.ofSeconds(20)).until(() -> readState(client, wait, member),
                        state -> state.resultEndpoint() != null || state.error() != null || state.drained());
        boolean duplicate = key.equals("duplicate");
        System.out.println(FORMAT + " key=" + key + " anonymous=401 outsider=403 query=" + accepted.queryId()
                + " state=" + result.state() + " error=" + result.error());
        boolean referenced = key.equals("referenced");
        if (key.equals("append")) {
            assertThat(result.error()).isNull();
            assertEquals("FINISHED", result.state());
            assertEquals("NONE", result.resultDisposition().name());
            assertThat(result.resultEndpoint()).isNull();
            assertEquals(1L, result.stats().rowsWritten().longValue());
            assertEquals(1L, result.stats().affectedRows().longValue());
        } else if (referenced) {
            assertThat(result.error()).isNotNull();
            assertEquals("AI-0007", result.error().errorCode());
            assertThat(result.error().message()).contains("a managed Iceberg generated column references this model");
            assertThat(result.resultEndpoint()).isNull();
        } else if (duplicate) {
            assertThat(result.error()).isNotNull();
            assertEquals(org.pangrova.common.enums.PangrovaErrorCode.METADATA_METASTORE_ERROR.getCode(),
                    result.error().errorCode());
            assertEquals(FORMAT + " CREATE rejected: CONFLICT", result.error().message());
            assertThat(result.resultEndpoint()).isNull();
        } else {
            assertThat(result.error()).isNull();
            if (expected != null || key.equals("model")) assertThat(result.resultEndpoint()).isNotNull();
            if (result.resultEndpoint() != null) {
                try (var fetcher = new FlightResultFetcher();
                        var cursor = fetcher.open(result.resultEndpoint(), System.currentTimeMillis() + 10_000)) {
                    if (key.equals("model")) {
                        assertTrue(cursor.next());
                        assertThat(cursor.columns()).hasSize(1);
                        assertEquals("Embedding model 'local_all_minilm' created", cursor.value(0).toString());
                    } else if (key.startsWith("describe")) {
                        assertThat(cursor.columns()).hasSize(2);
                        assertEquals("column_name", cursor.columns().get(0).name());
                        assertEquals("data_type", cursor.columns().get(1).name());
                        for (String column : expected.split(",")) {
                            assertTrue(cursor.next());
                            assertEquals(column, cursor.value(0).toString());
                            assertEquals("BIGINT", cursor.value(1).toString());
                        }
                        System.out.println("PASS Paimon " + key + " exposes " + expected);
                    } else if (expected != null) {
                        assertTrue(cursor.next());
                        assertThat(cursor.columns()).hasSize(1);
                        assertEquals(key.startsWith("tables") ? "table_name" : "schema_name",
                                cursor.columns().get(0).name());
                        assertEquals(expected, cursor.value(0).toString());
                    }
                    assertThat(cursor.next()).isFalse();
                }
            }
        }
        var drain = path + "?afterVersion=0&waitMs=5000&until=DRAINED";
        await().atMost(Duration.ofSeconds(20))
                .until(() -> Boolean.TRUE.equals(readState(client, drain, member).drained()));
        assertEquals(duplicate || referenced ? "FAILED" : "FINISHED", readState(client, path, member).state());
        assertEquals(accepted, json.readValue(execute(client, original, 200), SubmitQueryResponse.class));
        return accepted.queryId();
    }
}

package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.client.query.SqlSessionRevisionResponse;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.transport.client.FlightResultFetcher;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.bearer;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.execute;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.post;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.readState;

/** Exercise authenticated rule SQL over HTTP and Flight in two separately admitted Coordinator processes. */
record LiveQualityRuleSql(HttpClient client, String root, String member, String outsider, Path directory) {
    private static final String SCHEMA = LiveMetaQueryHost.LANCE_QUALITY ? "raw" : "sales";
    private static final String TABLE = LiveMetaQueryHost.LANCE_QUALITY ? "events" : "orders";
    private static final String TARGET = "lake." + SCHEMA + "." + TABLE;
    private static final String CREATE =
            "CREATE DATA QUALITY RULE positive ON " + TARGET + " CHECK (id > 0) SEVERITY WARNING";
    private static final String SHOW = "SHOW DATA QUALITY RULES ON " + TARGET;
    private static final String DROP = "DROP DATA QUALITY RULE positive ON " + TARGET;

    private void verifyWrite(String rule) throws Exception {
        String execution = Files.readString(directory.resolve("insert-query"));
        var parts = rule.split("/");
        var route = root + "query/" + execution + "/quality/" + parts[1]
                + "?catalog=lake&schema=sales&table=orders&table_id=";
        var request = HttpRequest.newBuilder(URI.create(route + parts[0])).GET();
        execute(client, request.copy(), 401);
        var m = JsonMapperFactory.shared().readTree(execute(client, bearer(request.copy(), member), 200));
        assertEquals(5, m.size());
        assertEquals(Long.parseLong(parts[1]), m.required("rule_id").longValue());
        assertEquals(5L, m.required("total_rows").longValue());
        assertEquals(2L, m.required("failed_rows").longValue());
        assertThat(m.required("committed_revision").longValue()).isPositive();
        assertThat(m.required("passed").booleanValue()).isFalse();
        execute(client, bearer(HttpRequest.newBuilder(URI.create(route + UUID.randomUUID())).GET(), member), 404);
        System.out.println("PASS private write measurement authenticated rule and 5/2 " + execution);
    }

    private void verifyReceipt(boolean blocked) throws Exception {
        var json = JsonMapperFactory.shared();
        var id = Files.readString(directory.resolve("insert-query"));
        var original = directory.resolve("insert-original-ticket");
        var uri = URI.create(root + "query/" + id + "/receipt-recovery");
        var query = HttpRequest.newBuilder(uri).GET().header(
                org.pangrova.common.client.query.QueryOwnerEndpoint.ROUTE_HEADER, Files.readString(original));
        Files.delete(original);
        execute(client, query.copy(), 401);
        execute(client, bearer(HttpRequest.newBuilder(uri).GET(), member), 404);
        execute(client, bearer(query.copy(), outsider), 404);
        var first = execute(client, bearer(query.copy(), member), 200);
        var result = json.readValue(first,org.pangrova.common.client.query.QueryStatusResponse.class);
        assertEquals(id, result.queryId());
        assertEquals(blocked ? "FAILED" : "FINISHED", result.state());
        assertThat(result.recovered()).isTrue();
        assertThat(result.drained()).isTrue();
        if (!blocked) assertThat(result.error()).isNull();
        assertThat(result.resultEndpoint()).isNull();
        if (!blocked) assertEquals("NONE", result.resultDisposition().name());
        assertEquals(first,execute(client,bearer(query.copy(),member),200));
        System.out.println("PASS independent coordinator original INSERT HTTP 401, outsider 404, missing ticket 404, original proof twice recovered and drained");
    }

    static void verify(SignedOidcIssuer issuer, int port, Path directory, boolean restart, boolean remote,
            CoordinatorBootstrap scheduled, LiveMetaQueryHost.QualityWrite write) throws Exception {
        var sql = new LiveQualityRuleSql(HttpClient.newHttpClient(), "http://127.0.0.1:" + port + "/v1/",
                issuer.token("pangrova", true, "lake-owner"), issuer.token("pangrova", true, "lake-owne"), directory);
        var state = directory.resolve("quality-owner-binding");
        if (restart && write.enabled()) {
            sql.verifyWrite(Files.readString(state));
            sql.verifyReceipt(write == LiveMetaQueryHost.QualityWrite.ERROR);
            assertEquals(SCHEMA, sql.executeRule("schemas-restart", "SHOW SCHEMAS IN lake", null));
            assertEquals(TABLE, sql.executeRule("tables-restart", "SHOW TABLES IN lake." + SCHEMA, null));
            return;
        }
        if (restart) {
            assertEquals(Files.readString(state), sql.executeRule("restart", SHOW, null));
            assertEquals(SCHEMA, sql.executeRule("schemas-restart", "SHOW SCHEMAS IN lake", null));
            assertEquals(TABLE, sql.executeRule("tables-restart", "SHOW TABLES IN lake." + SCHEMA, null));
            System.out.println("PASS quality SHOW after Rust and Coordinator restart retained the second rule");
            return;
        }
        var uri = URI.create(sql.root + "sql-sessions");
        var session = JsonMapperFactory.shared().readValue(execute(sql.client,
                bearer(post(uri, "quality-session"), sql.member), 200), SqlSessionRevisionResponse.class);
        if (remote) assertEquals("5", sql.executeRule("count", "SELECT COUNT(*) FROM lake.sales.orders", session));
        else if (!LiveMetaQueryHost.LANCE_QUALITY) {
            var column = "ALTER TABLE lake.sales.orders ALTER COLUMN id ";
            sql.executeRule("tag-set", column + "SET TAG sensitivity_level = 'RESTRICTED'", session);
            sql.executeRule("tag-unset", column + "UNSET TAG sensitivity_level", session);
        }
        if (write.enabled()) {
            boolean blocked = write == LiveMetaQueryHost.QualityWrite.ERROR;
            String rule = sql.executeRule(blocked ? "create-error" : "create",
                    blocked ? CREATE.replace("WARNING", "ERROR") : CREATE, session);
            Files.writeString(state, rule);
            sql.executeRule(blocked ? "insert-blocked" : "insert", "INSERT INTO lake.sales.orders VALUES (9)", session);
            sql.verifyWrite(rule);
            execute(sql.client, bearer(HttpRequest.newBuilder(URI.create(uri + "/" + session.sessionId()))
                    .DELETE(), sql.member), 204);
            return;
        }
        var rule = sql.executeRule("create", scheduled == null ? CREATE : CREATE + " SCHEDULE '* * * * *'", session);
        if (scheduled != null) verifyScheduled(scheduled, directory, rule);
        sql.executeRule("duplicate", CREATE, session);
        assertEquals(rule, sql.executeRule("show", SHOW, null));
        assertEquals(rule, sql.executeRule("drop", DROP, session));
        var replacement = sql.executeRule("replace", CREATE, session);
        assertEquals(rule.split("/")[0], replacement.split("/")[0]);
        assertTrue(Long.parseLong(replacement.split("/")[1]) > Long.parseLong(rule.split("/")[1]));
        if (remote && scheduled == null) {
            var second = sql.executeRule("second", CREATE.replace("positive", "above_two").replace("> 0", "> 2"),
                    session);
            assertEquals(replacement.split("/")[0], second.split("/")[0]);
            assertEquals(replacement + "/" + second.split("/")[1],
                    sql.executeRule("run", "RUN DATA QUALITY CHECK ON lake.sales.orders", session));
        }
        assertEquals(SCHEMA, sql.executeRule("schemas", "SHOW SCHEMAS FROM lake", session));
        assertEquals(TABLE, sql.executeRule("tables", "SHOW TABLES FROM lake." + SCHEMA, session));
        Files.writeString(state, replacement);
        execute(sql.client, bearer(HttpRequest.newBuilder(URI.create(uri + "/" + session.sessionId()))
                .DELETE(), sql.member), 204);
    }

    private static void verifyScheduled(CoordinatorBootstrap host, Path directory, String rule) throws Exception {
        var manager = host.getQueryManager();
        long id = Long.parseLong(rule.split("/")[1]);
        var first = java.time.Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MINUTES);
        var candidates = java.util.stream.LongStream.rangeClosed(0, 3).mapToObj(minute ->
                org.pangrova.metastore.client.SourceIssuerIntentCodec.scheduledRunId(
                        "tenant-a", id, first.plusSeconds(60 * minute))).toList();
        var execution = await().pollInterval(Duration.ofMillis(250)).atMost(Duration.ofSeconds(155))
                .until(() -> candidates.stream().filter(q -> manager.getStateMachine(q) != null)
                        .findFirst().orElse(null), java.util.Objects::nonNull);
        var state = manager.getStateMachine(execution);
        await().atMost(Duration.ofSeconds(30)).until(() -> state.status().drained());
        assertEquals("FINISHED", state.status().state().name(), () -> state.status().toString());
        var run = (MetaScheduledQualityRun) state.scheduledQualityRead().orElseThrow();
        var original = run.acceptance().orElseThrow().initial();
        var anchorLimit = original.owner().anchor().expiresAt().minusNanos(1_000)
                .truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        assertEquals(java.util.Collections.min(java.util.List.of(run.executionDeadline(), anchorLimit)),
                original.admissionExpiry(), "Scheduled execution must preserve its original query and anchor limits");
        Files.writeString(directory.resolve("quality-measurement"), execution + "/" + id + "/" + rule.split("/")[0]);
        System.out.println("PASS scheduled quality parent finished under the original elected occurrence");
    }

    private String executeRule(String key, String statement, SqlSessionRevisionResponse session) throws Exception {
        var json = JsonMapperFactory.shared();
        var query = root + "query/";
        var request = HttpRequest.newBuilder(URI.create(query + "submit")).header("Idempotency-Key", "quality-" + key)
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
        var ready = await().pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(250))
                .atMost(Duration.ofSeconds(20)).until(() -> readState(client, wait, member),
                        state -> state.resultEndpoint() != null || state.error() != null || state.drained());
        System.out.println("QUALITY key=" + key + " anonymous=401 outsider=403 query=" + accepted.queryId()
                + " state=" + ready.state() + " error=" + ready.error());
        String binding = "";
        boolean denied = key.equals("duplicate") || key.equals("insert-blocked");
        if ((key.equals("count") || key.equals("run")) && ready.error() != null) {
            var cleanup = path + "?afterVersion=0&waitMs=5000&until=DRAINED";
            await().atMost(Duration.ofSeconds(25))
                    .until(() -> Boolean.TRUE.equals(readState(client, cleanup, member).drained()));
        }
        if (key.equals("insert")) {
            assertEquals("FINISHED", ready.state());
            assertThat(ready.error()).isNull();
            assertThat(ready.resultEndpoint()).isNull();
            assertEquals("NONE", ready.resultDisposition().name());
            assertEquals(1L, ready.stats().rowsWritten().longValue());
            assertEquals(1L, ready.stats().affectedRows().longValue());
        } else if (key.equals("insert-blocked")) {
            assertEquals("FAILED", ready.state());
            assertThat(ready.error()).isNotNull();
            assertEquals(org.pangrova.common.enums.PangrovaErrorCode.GOVERNANCE_QUALITY_CHECK_FAILED.getCode(),
                    ready.error().errorCode());
            assertEquals("Write blocked by quality rules", ready.error().message());
            assertThat(ready.resultEndpoint()).isNull();
        } else if (denied) {
            assertEquals("FAILED", ready.state());
            assertThat(ready.error()).isNotNull();
            assertEquals(org.pangrova.common.enums.PangrovaErrorCode.METADATA_METASTORE_ERROR.getCode(),
                    ready.error().errorCode());
            assertThat(ready.error().message()).endsWith("CONFLICT");
            assertThat(ready.resultEndpoint()).isNull();
        } else if (key.startsWith("tag-")) {
            assertThat(ready.error()).isNull();
            if (ready.resultEndpoint() != null) {
                try (var fetcher = new FlightResultFetcher();
                        var cursor = fetcher.open(ready.resultEndpoint(), System.currentTimeMillis() + 10_000)) {
                    assertThat(cursor.next()).isFalse();
                }
            }
        } else {
            assertThat(ready.error()).as("Quality rule SQL %s", key).isNull();
            assertThat(ready.resultEndpoint()).isNotNull();
            try (var fetcher = new FlightResultFetcher();
                    var cursor = fetcher.open(ready.resultEndpoint(), System.currentTimeMillis() + 10_000)) {
                assertTrue(cursor.next());
                if (key.equals("count")) {
                    assertThat(cursor.columns()).hasSize(1);
                    binding = cursor.value(0).toString();
                } else if (key.startsWith("schemas") || key.startsWith("tables")) {
                    assertThat(cursor.columns()).hasSize(1);
                    assertEquals(key.startsWith("tables") ? "table_name" : "schema_name",
                            cursor.columns().get(0).name());
                    binding = cursor.value(0).toString();
                } else {
                    long rule = Long.parseLong(cursor.value(0).toString());
                    assertTrue(rule > 0);
                    assertEquals(key.endsWith("second") ? "above_two" : "positive", cursor.value(1).toString());
                    var table = UUID.fromString(cursor.value(2).toString());
                    binding = table + "/" + rule;
                    if (key.equals("run")) {
                        assertEquals("false", cursor.value(3).toString());
                        assertEquals("5", cursor.value(4).toString());
                        assertEquals("2", cursor.value(5).toString());
                        assertThat(cursor.value(8).toString()).matches("[0-9a-f]{64}");
                        assertThat(cursor.value(9).toString()).isNotBlank();
                        var firstDigest = cursor.value(8).toString();
                        var source = cursor.value(9).toString();
                        assertTrue(cursor.next());
                        long second = Long.parseLong(cursor.value(0).toString());
                        assertTrue(second > rule);
                        assertEquals("above_two", cursor.value(1).toString());
                        assertEquals(table.toString(), cursor.value(2).toString());
                        assertEquals("false", cursor.value(3).toString());
                        assertEquals("5", cursor.value(4).toString());
                        assertEquals("3", cursor.value(5).toString());
                        assertThat(cursor.value(8).toString()).matches("[0-9a-f]{64}").isNotEqualTo(firstDigest);
                        assertEquals(source, cursor.value(9).toString());
                        Files.writeString(directory.resolve("quality-measurement"), accepted.queryId()
                                + "/" + rule + "/" + table + "/" + firstDigest + "/" + second + "/" + cursor.value(8));
                        binding += "/" + second;
                        System.out.println("PASS same snapshot, 5 rows, 2 and 3 failures on two ordered rules");
                    } else {
                        assertEquals(key.equals("create-error") ? "ERROR" : "WARNING", cursor.value(4).toString());
                    }
                }
                assertThat(cursor.next()).isFalse();
                System.out.println("QUALITY " + key + " binding=" + binding);
            }
        }
        // Use the bounded owner drain wait to preserve the HTTP request budget.
        var drain = path + "?afterVersion=0&waitMs=5000&until=DRAINED";
        await().pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(250)).atMost(Duration.ofSeconds(20))
                .until(() -> Boolean.TRUE.equals(readState(client, drain, member).drained()));
        assertEquals(denied ? "FAILED" : "FINISHED", readState(client, path, member).state());
        assertEquals(accepted, json.readValue(execute(client, original, 200), SubmitQueryResponse.class));
        if (key.startsWith("insert")) {
            Files.writeString(directory.resolve("insert-query"), accepted.queryId());
            Files.writeString(directory.resolve("insert-original-ticket"), accepted.ownerEndpoint().routeTicket());
        }
        if (key.equals("count")) Files.writeString(directory.resolve("audit-count-id"), accepted.queryId());
        return binding;
    }
}

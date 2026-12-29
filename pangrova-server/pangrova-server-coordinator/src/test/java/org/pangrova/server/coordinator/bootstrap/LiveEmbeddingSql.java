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
record LiveEmbeddingSql(HttpClient client, String root, String member, String outsider) {
    private static float[] expectedEmbedding;

    static void expected(float[] expected) {
        assertThat(expected).hasSize(384);
        expectedEmbedding = expected.clone();
    }

    private static final String MODEL = "local_all_minilm";
    private static final String ALTER = "ALTER EMBEDDING MODEL " + MODEL
            + " SET (expected_version = 0, max_batch_size = 8)";

    static String createModel() {
        var endpoint = System.getProperty("pangrova.test.embedding.endpoint");
        return "CREATE EMBEDDING MODEL " + MODEL + " (provider = 'openai-compatible', "
                + "endpoint = '" + endpoint + "', dimension = 384, authentication = 'none', "
                + "max_batch_size = 8, max_requests_per_second = 32, "
                + "query_prefix = 'Pangrova retrieval query: ', document_prefix = 'Pangrova stored document: ')";
    }

    static void verify(SignedOidcIssuer issuer, int port, boolean restart) throws Exception {
        var sql = new LiveEmbeddingSql(HttpClient.newHttpClient(), "http://127.0.0.1:" + port + "/v1/",
                issuer.token("pangrova", true, "lake-owner"), issuer.token("pangrova", true, "lake-owne"));
        if (!restart) {
            var sessions = URI.create(sql.root + "sql-sessions");
            var session = JsonMapperFactory.shared().readValue(execute(sql.client,
                    bearer(post(sessions, "embedding-session"), sql.member), 200), SqlSessionRevisionResponse.class);
            var create = createModel();
            sql.run("create", create, session, null);
            sql.run("duplicate", create, session, "AI-0002");
            sql.run("alter", ALTER, session, null);
            sql.run("invoke", "SELECT AI_EMBED('local_all_minilm', 'Pangrova red apple') AS embedding", null, null);
            sql.run("stale", ALTER, session, "AI-0005");
            sql.run("unproven", "DROP EMBEDDING MODEL " + MODEL, session, "AI-0007");
            sql.run("forbidden", "DROP EMBEDDING MODEL ungranted", session, "AI-0006");
            execute(sql.client, bearer(HttpRequest.newBuilder(URI.create(sessions + "/" + session.sessionId()))
                    .DELETE(), sql.member), 204);
        }
        sql.run(restart ? "show-restart" : "show", "SHOW EMBEDDING MODELS", null, null);
    }

    private void run(String key, String statement, SqlSessionRevisionResponse session,
            String expected) throws Exception {
        var json = JsonMapperFactory.shared();
        var query = root + "query/";
        var request = HttpRequest.newBuilder(URI.create(query + "submit")).header("Idempotency-Key", "embedding-" + key)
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
        System.out.println("EMBEDDING key=" + key + " anonymous=401 outsider=403 query=" + accepted.queryId()
                + " state=" + result.state() + " error=" + result.error());
        if (expected != null) {
            assertThat(result.error()).isNotNull();
            assertEquals(expected, result.error().errorCode());
            assertThat(result.resultEndpoint()).isNull();
        } else {
            assertThat(result.error()).isNull();
            assertThat(result.resultEndpoint()).isNotNull();
            try (var fetcher = new FlightResultFetcher();
                    var cursor = fetcher.open(result.resultEndpoint(), System.currentTimeMillis() + 10_000)) {
                assertTrue(cursor.next());
                if (key.equals("invoke")) {
                    assertThat(cursor.columns()).hasSize(1);
                    assertEquals("embedding", cursor.columns().get(0).name());
                    var vector = (float[]) cursor.value(0);
                    assertThat(vector).hasSize(384);
                    for (int i = 0; i < vector.length; i++) {
                        assertThat(vector[i]).isFinite().isCloseTo(expectedEmbedding[i],
                                org.assertj.core.data.Offset.offset(1e-5f));
                    }
                    System.out.println("PASS AI_EMBED returned all 384 real provider coordinates");
                } else if (key.startsWith("show")) {
                    assertThat(cursor.columns()).extracting(column -> column.name())
                            .containsExactly("name", "provider", "endpoint", "dimension", "max_batch_size",
                                    "version", "deployment_version", "deployment_signature_sha256");
                    assertEquals(MODEL, cursor.value(0).toString());
                    assertEquals("openai-compatible", cursor.value(1).toString());
                    assertEquals("384", cursor.value(3).toString());
                    assertEquals("8", cursor.value(4).toString());
                    assertEquals("1", cursor.value(5).toString());
                    assertThat(cursor.value(6).toString()).isNotBlank();
                    assertThat(cursor.value(7).toString()).matches("[a-f0-9]{64}");
                } else {
                    assertThat(cursor.columns()).hasSize(1);
                    assertEquals("Embedding model '" + MODEL + "' "
                            + (key.equals("create") ? "created" : "altered to version 1"), cursor.value(0).toString());
                }
                assertThat(cursor.next()).isFalse();
            }
        }
        var drain = path + "?afterVersion=0&waitMs=5000&until=DRAINED";
        await().atMost(Duration.ofSeconds(20))
                .until(() -> Boolean.TRUE.equals(readState(client, drain, member).drained()));
        assertEquals(expected != null ? "FAILED" : "FINISHED", readState(client, path, member).state());
        assertEquals(accepted, json.readValue(execute(client, original, 200), SubmitQueryResponse.class));
    }
}

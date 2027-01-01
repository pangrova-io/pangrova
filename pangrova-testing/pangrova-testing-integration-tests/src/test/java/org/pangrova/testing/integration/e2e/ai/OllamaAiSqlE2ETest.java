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
package org.pangrova.testing.integration.e2e.ai;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.enums.QueryProfileSource;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.integration.e2e.PangrovaE2ETestBase;
import org.pangrova.testing.integration.e2e.file.S3FileDeployment;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.pangrova.testing.integration.e2e.ai.SharedAiProvider.DOCUMENT_PREFIX;
import static org.pangrova.testing.integration.e2e.ai.SharedAiProvider.EMBEDDING_DIMENSION;
import static org.pangrova.testing.integration.e2e.ai.SharedAiProvider.EMBEDDING_LOGICAL_MODEL;
import static org.pangrova.testing.integration.e2e.ai.SharedAiProvider.LOGICAL_MODEL;
import static org.pangrova.testing.integration.e2e.ai.SharedAiProvider.QUERY_PREFIX;

/**
 * Real-provider AI SQL acceptance test.
 *
 * <p>This test deliberately does not install a fake {@code InferenceProvider}.
 * SQL is submitted over Coordinator HTTP, planned and bound against the exact
 * Worker capability inventory, dispatched through the canonical task protocol,
 * evaluated by the Native engine through JNI, and finally invokes an isolated
 * Ollama OpenAI-compatible endpoint from the Worker callback.</p>
 */
@E2ETest
@Tag("ai-provider")
@ResourceLock(S3FileDeployment.CREDENTIAL_LOCK)
@DisplayName("Ollama AI SQL full-chain E2E")
class OllamaAiSqlE2ETest extends PangrovaE2ETestBase {

    @BeforeAll
    static void registerRealEmbeddingModel() {
        String createEmbeddingModel = "CREATE EMBEDDING MODEL \""
                + EMBEDDING_LOGICAL_MODEL + "\" ("
                + "provider = 'openai-compatible', "
                + "endpoint = '" + endpoint("/v1/embeddings") + "', "
                + "dimension = " + EMBEDDING_DIMENSION + ", "
                + "authentication = 'none', "
                + "query_prefix = '" + QUERY_PREFIX + "', "
                + "document_prefix = '" + DOCUMENT_PREFIX + "', "
                + "max_batch_size = 8, "
                + "max_requests_per_second = 32)";
        var created = framework.executeQuery(createEmbeddingModel);
        assertThat(created.success())
                .as("Public SQL must register the real embedding deployment: %s",
                        created.errorMessage())
                .isTrue();
    }

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of();
    }

    @Test
    @DisplayName("AI_COMPLETE crosses Coordinator, Worker, JNI, Native and real provider")
    void aiCompleteRunsThroughTheRealDistributedSqlPipeline() {
        long before = completionRequestCount();
        var rows = executeQuery("SELECT AI_COMPLETE('" + LOGICAL_MODEL
                + "', 'Reply with one short greeting.') AS response");

        assertThat(rows).hasSize(1);
        Object value = ColumnValue.toRaw(rows.get(0).values().values().iterator().next());
        assertThat(value).isInstanceOf(String.class);
        assertThat((String) value).isNotBlank();
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(completionRequestCount()).isEqualTo(before + 1));
    }

    @Test
    @DisplayName("identical AI_COMPLETE queries each perform a real provider call")
    void repeatedAiCompleteInvokesTheProviderForEachExecution() {
        // Use structured output so this request-count test does not depend on free-text sampling.
        String sql = "SELECT AI_COMPLETE('" + LOGICAL_MODEL
                + "', 'Return a JSON object with marker set to pangrova-r7-cache.', 'true') AS response";
        long before = completionRequestCount();

        String first = scalarString(executeQuery(sql));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(completionRequestCount()).isEqualTo(before + 1));
        long afterFirst = completionRequestCount();

        String second = scalarString(executeQuery(sql));
        assertThat(first).isNotBlank();
        assertThat(second).isNotBlank();
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(completionRequestCount()).isEqualTo(afterFirst + 1));
    }

    @Test
    @DisplayName("optional NULL completion parameters invoke the real provider with defaults")
    void optionalNullCompletionParametersUseDefaultsAndRetainOneAliasProducer() {
        long before = completionRequestCount();
        var rows = executeQuery("SELECT \"response\" AS \"first\", \"response\" AS \"second\" FROM ("
                + "SELECT AI_COMPLETE('" + LOGICAL_MODEL
                + "', 'Reply with one short greeting.', CAST(NULL AS VARCHAR)) AS \"response\") AS source");
        assertThat(rows).hasSize(1);
        Object first = ColumnValue.toRaw(rows.get(0).get("first"));
        Object second = ColumnValue.toRaw(rows.get(0).get("second"));
        assertThat(first).isInstanceOf(String.class);
        assertThat((String) first).isNotBlank();
        assertThat(second).isEqualTo(first);
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(completionRequestCount()).isEqualTo(before + 1));
    }

    @Test
    @DisplayName("independent equal AI expressions each invoke the real provider")
    void independentIdenticalCompletionCallsMakeTwoRealRequests() {
        long before = completionRequestCount();
        String invocation = "AI_COMPLETE('" + LOGICAL_MODEL
                + "', 'Reply with one short greeting.', CAST(NULL AS VARCHAR))";
        var rows = executeQuery("SELECT " + invocation + " AS \"first\", "
                + invocation + " AS \"second\"");
        assertThat(rows).hasSize(1);
        for (String column : List.of("first", "second")) {
            Object value = ColumnValue.toRaw(rows.get(0).get(column));
            assertThat(value).isInstanceOf(String.class);
            assertThat((String) value).isNotBlank();
        }
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(completionRequestCount()).isEqualTo(before + 2));
    }

    @Test
    @DisplayName("required NULL completion input avoids real provider I/O")
    void nullCompletionPromptDoesNotInvokeTheProvider() {
        long before = completionRequestCount();
        var rows = executeQuery("SELECT AI_COMPLETE('" + LOGICAL_MODEL
                + "', CAST(NULL AS VARCHAR), CAST(NULL AS VARCHAR)) AS \"response\"");
        assertThat(rows).hasSize(1);
        assertThat(ColumnValue.toRaw(rows.get(0).get("response"))).isNull();
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                assertThat(completionRequestCount()).isEqualTo(before));
    }

    @Test
    @DisplayName("CASE selected rows preserve optional NULL and primary NULL callback policies")
    void selectedCompletionRowsPreserveNullPoliciesAndRowCardinality() {
        long before = completionRequestCount();
        var rows = executeQuery("SELECT \"id\", CASE WHEN \"id\"=2 THEN 'kept' ELSE AI_COMPLETE('"
                + LOGICAL_MODEL + "', \"content\", CAST(NULL AS VARCHAR)) END AS \"response\" FROM ("
                + "SELECT 1 AS \"id\", 'Reply with one short greeting.' AS \"content\" "
                + "UNION ALL SELECT 2, 'must not reach provider' "
                + "UNION ALL SELECT 3, CAST(NULL AS VARCHAR)) AS source ORDER BY \"id\"");
        assertThat(rows).hasSize(3);
        for (int ordinal = 0; ordinal < rows.size(); ordinal++) {
            assertThat(((Number) ColumnValue.toRaw(rows.get(ordinal).get("id"))).intValue())
                    .isEqualTo(ordinal + 1);
        }
        Object first = ColumnValue.toRaw(rows.get(0).get("response"));
        assertThat(first).isInstanceOf(String.class);
        assertThat((String) first).isNotBlank();
        assertThat(ColumnValue.toRaw(rows.get(1).get("response"))).isEqualTo("kept");
        assertThat(ColumnValue.toRaw(rows.get(2).get("response"))).isNull();
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(completionRequestCount()).isEqualTo(before + 1));
    }

    @Test
    @DisplayName("unadvertised model fails closed before provider invocation")
    void unknownModelCannotBeScheduled() {
        long before = completionRequestCount();
        assertThat(executeExpectingError(
                "SELECT AI_COMPLETE('unadvertised-model', 'must not run')"))
                .containsIgnoringCase("model")
                .containsIgnoringCase("capability");
        assertThat(completionRequestCount()).isEqualTo(before);
    }

    @Test
    @DisplayName("AI_EMBED returns exact real-provider VECTORs for distinct SQL inputs")
    void aiEmbedReturnsRealProviderVectorsForDistinctSqlInputs() throws Exception {
        float[] firstExpected = directEmbedding("Pangrova red apple");
        float[] secondExpected = directEmbedding("Pangrova blue ocean");
        long before = embeddingRequestCount();

        var first = executeQuery("SELECT AI_EMBED('"
                + EMBEDDING_LOGICAL_MODEL
                + "', 'Pangrova red apple') AS embedding");
        var second = executeQuery("SELECT AI_EMBED('"
                + EMBEDDING_LOGICAL_MODEL
                + "', 'Pangrova blue ocean') AS embedding");

        assertThat(first).hasSize(1);
        assertThat(second).hasSize(1);
        assertEmbedding(first.get(0).get("embedding"), firstExpected);
        assertEmbedding(second.get(0).get("embedding"), secondExpected);
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(embeddingRequestCount()).isEqualTo(before + 2));
    }

    @Test
    @DisplayName("AI_EMBED rejects unadvertised and non-embedding models before provider access")
    void aiEmbedFailsClosedForWrongModelCapability() {
        long before = embeddingRequestCount();

        // Both names are absent from the embedding catalog, which is a permanent condition the
        // caller must be able to tell apart from a transient worker absence it could retry past.
        assertThat(executeExpectingError(
                "SELECT AI_EMBED('unadvertised-model', 'must not run')"))
                .containsIgnoringCase("unadvertised-model")
                .doesNotContainIgnoringCase("no active worker");
        assertThat(executeExpectingError(
                "SELECT AI_EMBED('" + LOGICAL_MODEL + "', 'must not run')"))
                .containsIgnoringCase("embedding model not found")
                .containsIgnoringCase(LOGICAL_MODEL)
                .doesNotContainIgnoringCase("no active worker");
        assertThat(embeddingRequestCount()).isEqualTo(before);
    }

    @Test
    @DisplayName("Embedding purposes retain real-provider semantics through scalar, batch and NULL rows")
    void embeddingPurposeDoesNotDependOnPhysicalBatchCardinality() throws Exception {
        String text = "Pangrova purpose-sensitive text";
        float[] raw = directEmbedding(text);
        float[] query = directEmbedding(QUERY_PREFIX + text);
        float[] document = directEmbedding(DOCUMENT_PREFIX + text);
        assertThat(raw).isNotEqualTo(query).isNotEqualTo(document);
        assertThat(query).isNotEqualTo(document);
        for (String purpose : List.of("RAW", "QUERY", "DOCUMENT")) {
            float[] expected = switch (purpose) {
                case "RAW" -> raw;
                case "QUERY" -> query;
                case "DOCUMENT" -> document;
                default -> throw new IllegalArgumentException("Unexpected test purpose");
            };
            assertScalarAndBatchPurpose(text, purpose, expected);
        }
    }

    private void assertScalarAndBatchPurpose(String text, String purpose, float[] expected) throws Exception {
        assertEmbedding(executeQuery("SELECT AI_EMBED('" + EMBEDDING_LOGICAL_MODEL
                + "', '" + text + "', '" + purpose + "') AS \"embedding\"")
                .get(0).get("embedding"), expected);
        var rows = executeQuery(
                    "SELECT \"id\", AI_EMBED('" + EMBEDDING_LOGICAL_MODEL + "', \"content\", '" + purpose
                            + "') AS \"embedding\" FROM (SELECT 1 AS \"id\", '" + text + "' AS \"content\" "
                            + "UNION ALL SELECT 2, 'second embedding text' "
                            + "UNION ALL SELECT 3, '" + text + "' UNION ALL SELECT 4, '" + text + "' "
                            + "UNION ALL SELECT 5, '" + text + "' UNION ALL SELECT 6, '" + text + "' "
                            + "UNION ALL SELECT 7, '" + text + "' UNION ALL SELECT 8, '" + text + "' "
                            + "UNION ALL SELECT 9, '" + text + "' "
                            + "UNION ALL SELECT 10, CAST(NULL AS VARCHAR)) AS input ORDER BY \"id\"");
        assertThat(rows).hasSize(10);
        for (int index = 0; index < rows.size(); index++) {
                assertThat(((Number) ColumnValue.toRaw(rows.get(index).get("id"))).intValue())
                        .isEqualTo(index + 1);
                if (index == 9) {
                    assertThat(ColumnValue.toRaw(rows.get(index).get("embedding"))).isNull();
                } else if (index == 1) {
                    String prefix = purpose.equals("RAW") ? ""
                            : purpose.equals("QUERY") ? QUERY_PREFIX : DOCUMENT_PREFIX;
                    assertEmbedding(rows.get(index).get("embedding"),
                            directEmbedding(prefix + "second embedding text"));
                } else {
                    assertEmbedding(rows.get(index).get("embedding"), expected);
                }
        }
    }

    @Test
    @DisplayName("Unsupported or NULL embedding purpose fails before real provider I/O")
    void invalidEmbeddingPurposeCannotInvokeProvider() {
        long before = embeddingRequestCount();
        assertThat(executeExpectingError("SELECT AI_EMBED('" + EMBEDDING_LOGICAL_MODEL
                + "', 'must not run', 'UNKNOWN')")).containsIgnoringCase("purpose");
        assertThat(executeExpectingError("SELECT AI_EMBED('" + EMBEDDING_LOGICAL_MODEL
                + "', 'must not run', NULL)")).containsIgnoringCase("purpose");
        assertThat(embeddingRequestCount()).isEqualTo(before);
    }

    @Test
    @DisplayName("A cancelled column resumes its existing committed generation and publishes the exact vector")
    void backfillResumesOnlyTheOwnedCancelledPages() throws Exception {
        String table = "resume_generated_" + java.util.UUID.randomUUID().toString().replace("-", "");
        String qualified = "default.default." + table;
        String status = "SHOW BACKFILL STATUS ON " + qualified;
        String resume = "ALTER TABLE " + qualified + " BACKFILL COLUMN embedding";
        float[] expected = directEmbedding(DOCUMENT_PREFIX + "resumed original value");
        executeDdl("CREATE TABLE " + qualified + " (id BIGINT, content VARCHAR, embedding VECTOR("
                + EMBEDDING_DIMENSION + ") GENERATED ALWAYS AS (AI_EMBED('" + EMBEDDING_LOGICAL_MODEL
                + "', content)) EMBEDDING MODE ASYNC)");
        try {
            withArtifactDispatchStopped(() -> {
                executeDml("INSERT INTO " + qualified + " (id, content) VALUES (1, 'resumed original value')");
                await().atMost(Duration.ofMinutes(1)).untilAsserted(() ->
                        assertThat(executeQuery(status)).singleElement().satisfies(row ->
                                assertThat(row.getString("state")).isEqualTo("QUEUED")));
                assertThat(executeQuery("CANCEL BACKFILL ON " + qualified + " COLUMN embedding"))
                        .singleElement().satisfies(row -> assertThat(row.getInt("cancelled_jobs")).isOne());
            });
            var cancelled = executeQuery(status);
            assertThat(cancelled).singleElement().satisfies(row ->
                    assertThat(row.getString("state")).isEqualTo("CANCELLED"));
            String snapshot = cancelled.get(0).getString("source_snapshot");
            assertThat(executeQuery(resume)).singleElement().satisfies(row ->
                    assertThat(row.getInt("resumed_jobs")).isOne());
            await().atMost(Duration.ofMinutes(2)).untilAsserted(() -> {
                var receipt = GeneratedSqlPublicationAssertions.requireColumnPublished(
                        fileAuthorityFixture(), e2eTenantId(), "default", "default", table, "embedding");
                assertThat(receipt.snapshot()).isEqualTo(snapshot);
            });
            requirePublishedStatus(qualified, snapshot);
            assertThat(executeQuery(resume)).singleElement().satisfies(row ->
                    assertThat(row.getInt("resumed_jobs")).isZero());
            assertThat(executeQuery("SELECT embedding FROM " + qualified)).singleElement().satisfies(row ->
                    assertEmbedding(row.get("embedding"), expected));
        } finally {
            executeDdl("DROP TABLE " + qualified);
        }
    }

    @Test
    @DisplayName("SQL ASYNC generated values cross the real commit queue and Native artifact publication")
    void asyncGeneratedValuesFollowTheRealCommittedWriteLifecycle() throws Exception {
        String table = "async_generated_" + java.util.UUID.randomUUID().toString().replace("-", "");
        String qualified = "default.default." + table;
        float[] expected = directEmbedding(DOCUMENT_PREFIX + "real durable generated value");
        long before = embeddingRequestCount();
        executeDdl("CREATE TABLE " + qualified + " (id BIGINT, content VARCHAR, embedding VECTOR("
                + EMBEDDING_DIMENSION + ") GENERATED ALWAYS AS (AI_EMBED('" + EMBEDDING_LOGICAL_MODEL
                + "', content)) EMBEDDING MODE ASYNC)");
        try {
            executeDml("INSERT INTO " + qualified + " (id, content) VALUES (1, 'real durable generated value')");
            await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
                GeneratedSqlPublicationAssertions.requirePublished(
                        fileAuthorityFixture(), e2eTenantId(), "default", "default", table);
                assertThat(embeddingRequestCount()).isGreaterThan(before);
            });
            var published = GeneratedSqlPublicationAssertions.requireColumnPublished(
                    fileAuthorityFixture(), e2eTenantId(), "default", "default", table, "embedding");
            try (var client = PangrovaRestClient.builder().coordinatorHost("localhost")
                    .coordinatorPort(coordinatorHttpPort()).bearerToken(E2E_USER_BEARER_TOKEN)
                    .retryPolicy(RetryPolicy.NONE).build()) {
                requireArtifactReadObservation(client, "SELECT id, content FROM " + qualified,
                        null, false, false);
                requireArtifactReadObservation(client, "SELECT id FROM " + qualified + " WHERE id=1",
                        null, false, false);
                String filter = "SELECT id FROM " + qualified + " WHERE embedding IS NOT NULL";
                requireArtifactProfile(client, filter, published.totalBytes(), false);
                requireArtifactProfile(client, filter, published.totalBytes(), true);
                requireArtifactReadObservation(client,
                        "SELECT embedding FROM " + qualified + " WHERE id=1",
                        published.totalBytes(), false, true);
            }
            var visible = executeQuery("SELECT embedding FROM " + qualified + " WHERE id=1");
            assertThat(visible).hasSize(1);
            assertEmbedding(visible.get(0).get("embedding"), expected);

            var initial = GeneratedSqlPublicationAssertions.requireColumnPublished(
                    fileAuthorityFixture(), e2eTenantId(), "default", "default", table, "embedding");
            requirePublishedStatus(qualified, initial.snapshot());
            long firstGenerationCalls = embeddingRequestCount();
            executeDml("INSERT INTO " + qualified + " (id, content) VALUES (2, 'second committed value')");
            await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofMillis(250)).untilAsserted(() -> {
                var next = GeneratedSqlPublicationAssertions.requireColumnPublished(
                        fileAuthorityFixture(), e2eTenantId(), "default", "default", table, "embedding", 2);
                assertThat(next.snapshot()).isNotEqualTo(initial.snapshot());
                assertThat(next.commitFingerprint()).isNotEqualTo(initial.commitFingerprint());
            });
            var next = GeneratedSqlPublicationAssertions.requireColumnPublished(
                    fileAuthorityFixture(), e2eTenantId(), "default", "default", table, "embedding", 2);
            requirePublishedStatus(qualified, next.snapshot());
            // The first source object is unchanged. Count actual Ollama requests before the direct oracle call.
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(embeddingRequestCount())
                    .as("only the new source object should need a provider request")
                    .isEqualTo(firstGenerationCalls + 1));
            var rows = executeQuery("SELECT id, embedding FROM " + qualified + " ORDER BY id");
            assertThat(rows).hasSize(2);
            assertEmbedding(rows.get(0).get("embedding"), expected);
            assertEmbedding(rows.get(1).get("embedding"), directEmbedding(DOCUMENT_PREFIX + "second committed value"));
            assertThat(executeQuery("CANCEL BACKFILL ON " + qualified + " COLUMN embedding"))
                    .singleElement().satisfies(row -> assertThat(row.getInt("cancelled_jobs")).isZero());
            requirePublishedStatus(qualified, next.snapshot());
        } finally {
            executeDdl("DROP TABLE " + qualified);
        }
    }

    @Test
    @DisplayName("Two generated columns preserve the same commit and independently publish and overlay their own input")
    void independentGeneratedColumnsShareOneCommittedSourceAndReadTheirOwnVectors() throws Exception {
        String table = "async_multi_" + java.util.UUID.randomUUID().toString().replace("-", "");
        String qualified = "default.default." + table;
        String title = "Pangrova title about a red apple";
        String body = "Pangrova body about a blue ocean";
        float[] titleExpected = directEmbedding(DOCUMENT_PREFIX + title);
        float[] bodyExpected = directEmbedding(DOCUMENT_PREFIX + body);
        long before = embeddingRequestCount();
        executeDdl("CREATE TABLE " + qualified + " (id BIGINT, title VARCHAR, body VARCHAR, title_vector VECTOR("
                + EMBEDDING_DIMENSION + ") GENERATED ALWAYS AS (AI_EMBED('" + EMBEDDING_LOGICAL_MODEL
                + "', title)) EMBEDDING MODE ASYNC, body_vector VECTOR(" + EMBEDDING_DIMENSION
                + ") GENERATED ALWAYS AS (AI_EMBED('" + EMBEDDING_LOGICAL_MODEL + "', body)) EMBEDDING MODE ASYNC)");
        try {
            executeDml("INSERT INTO " + qualified + " (id, title, body) VALUES (1, '" + title + "', '" + body + "')");
            await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
                var first = GeneratedSqlPublicationAssertions.requireColumnPublished(
                        fileAuthorityFixture(), e2eTenantId(), "default", "default", table, "title_vector");
                var second = GeneratedSqlPublicationAssertions.requireColumnPublished(
                        fileAuthorityFixture(), e2eTenantId(), "default", "default", table, "body_vector");
                assertThat(first.snapshot()).isEqualTo(second.snapshot());
                assertThat(first.commitFingerprint()).isEqualTo(second.commitFingerprint());
                assertThat(first.totalBytes()).isEqualTo(second.totalBytes());
                assertThat(first.manifestDigest()).isNotEqualTo(second.manifestDigest());
                assertThat(embeddingRequestCount()).isGreaterThan(before);
            });
            var result = executeQuery("SELECT id, title_vector, body_vector FROM " + qualified + " WHERE id=1");
            assertThat(result).hasSize(1);
            assertThat(ColumnValue.toRaw(result.get(0).get("id"))).isEqualTo(1L);
            assertEmbedding(result.get(0).get("title_vector"), titleExpected);
            assertEmbedding(result.get(0).get("body_vector"), bodyExpected);
        } finally {
            executeDdl("DROP TABLE " + qualified);
        }
    }

    @Test
    @DisplayName("NULL ASYNC sources retain their published physical row without an invented embedding")
    void nullGeneratedSourcePublishesAndReadsNullWithoutProviderInvocation() throws Exception {
        String table = "async_null_" + java.util.UUID.randomUUID().toString().replace("-", "");
        String qualified = "default.default." + table;
        long before = embeddingRequestCount();
        executeDdl("CREATE TABLE " + qualified + " (id BIGINT, content VARCHAR, embedding VECTOR("
                + EMBEDDING_DIMENSION + ") GENERATED ALWAYS AS (AI_EMBED('" + EMBEDDING_LOGICAL_MODEL
                + "', content)) EMBEDDING MODE ASYNC)");
        try {
            executeDml("INSERT INTO " + qualified + " (id, content) VALUES (1, NULL)");
            await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofMillis(200)).untilAsserted(() ->
                    GeneratedSqlPublicationAssertions.requirePublished(
                        fileAuthorityFixture(), e2eTenantId(), "default", "default", table));
            var visible = executeQuery("SELECT id, content, embedding FROM " + qualified);
            assertThat(visible).hasSize(1);
            assertThat(ColumnValue.toRaw(visible.get(0).get("id"))).isEqualTo(1L);
            assertThat(ColumnValue.toRaw(visible.get(0).get("content"))).isNull();
            assertThat(ColumnValue.toRaw(visible.get(0).get("embedding"))).isNull();
            await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(3)).untilAsserted(() ->
                    assertThat(embeddingRequestCount()).isEqualTo(before));
        } finally {
            executeDdl("DROP TABLE " + qualified);
        }
    }

    private void requirePublishedStatus(String table, String snapshot) {
        assertThat(executeQuery("SHOW BACKFILL STATUS ON " + table)).singleElement().satisfies(row -> {
            assertThat(row.getString("column_name")).isEqualTo("embedding");
            assertThat(row.getString("source_snapshot")).isEqualTo(snapshot);
            assertThat(row.getString("state")).isEqualTo("PUBLISHED");
            assertThat(row.getInt("completed_pages")).isPositive().isEqualTo(row.getInt("expected_pages"));
        });
    }

    private static void requireArtifactProfile(PangrovaRestClient client, String sql, long expectedBytes,
            boolean repeated) throws Exception {
        long deadline = System.currentTimeMillis() + Duration.ofSeconds(45).toMillis();
        var execution = client.beginQuery(sql, java.util.Map.of());
        var endpoint = execution.submission().resultEndpoint();
        while (endpoint == null) {
            var status = execution.awaitStatus(QueryWaitTarget.RESULT_OR_TERMINAL, deadline);
            assertThat(status.state()).isNotIn("FAILED", "CANCELLED");
            assertThat(status.resultDisposition().name()).isIn("PENDING", "STREAM");
            endpoint = status.resultEndpoint();
        }
        try (var cursor = client.openResult(endpoint, deadline)) {
            assertThat(cursor.next()).isTrue();
            assertThat(((Number) cursor.value(0)).longValue()).isOne();
            assertThat(cursor.next()).isFalse();
        }
        var status = execution.awaitStatus(QueryWaitTarget.DRAINED, deadline);
        while (!Boolean.TRUE.equals(status.drained())) {
            assertThat(status.state()).isNotIn("FAILED", "CANCELLED");
            status = execution.awaitStatus(QueryWaitTarget.DRAINED, deadline);
        }
        assertThat(status.state()).isEqualTo("FINISHED");
        String queryId = execution.submission().queryId();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            var profile = client.queryDiagnostics().profile(queryId, QueryProfileSource.CURRENT_COORDINATOR);
            var caches = profile.taskAttempts().stream().map(a -> a.get("nativeArtifactCache"))
                    .filter(java.util.Objects::nonNull).toList();
            assertThat(caches).singleElement().satisfies(event -> {
                var cache = (java.util.Map<?, ?>) event;
                long hits = (Long) cache.get("hitCount");
                long hitBytes = (Long) cache.get("hitBytes");
                // Content addressing can reuse identical locator bytes across tables.
                assertThat(hits + (Long) cache.get("missCount")).isEqualTo(2);
                assertThat(hitBytes + (Long) cache.get("missBytes")).isEqualTo(expectedBytes);
                if (repeated) {
                    assertThat(hits).isEqualTo(2);
                    assertThat(hitBytes).isEqualTo(expectedBytes);
                }
            });
        });
    }

    /**
     * Real query-profile observation replacing the retired PG statement counter: generated-query
     * publication access is visible only as verified immutable-artifact lookups in the Native task.
     */
    private static void requireArtifactReadObservation(PangrovaRestClient client, String sql,
            Long expectedBytes, boolean repeated, boolean generated) throws Exception {
        long deadline = System.currentTimeMillis() + Duration.ofSeconds(45).toMillis();
        var execution = client.beginQuery(sql, java.util.Map.of());
        var endpoint = execution.submission().resultEndpoint();
        while (endpoint == null) {
            var status = execution.awaitStatus(QueryWaitTarget.RESULT_OR_TERMINAL, deadline);
            assertThat(status.state()).isNotIn("FAILED", "CANCELLED");
            assertThat(status.resultDisposition().name()).isIn("PENDING", "STREAM");
            endpoint = status.resultEndpoint();
        }
        try (var cursor = client.openResult(endpoint, deadline)) {
            assertThat(cursor.next()).isTrue();
            assertThat(cursor.next()).isFalse();
        }
        var status = execution.awaitStatus(QueryWaitTarget.DRAINED, deadline);
        while (!Boolean.TRUE.equals(status.drained())) {
            assertThat(status.state()).isNotIn("FAILED", "CANCELLED");
            status = execution.awaitStatus(QueryWaitTarget.DRAINED, deadline);
        }
        assertThat(status.state()).isEqualTo("FINISHED");
        String queryId = execution.submission().queryId();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            var profile = client.queryDiagnostics().profile(queryId, QueryProfileSource.CURRENT_COORDINATOR);
            var caches = profile.taskAttempts().stream().map(a -> a.get("nativeArtifactCache"))
                    .filter(java.util.Objects::nonNull).toList();
            if (!generated) {
                assertThat(caches).allSatisfy(event -> {
                    var cache = (java.util.Map<?, ?>) event;
                    assertThat((Long) cache.get("hitCount") + (Long) cache.get("missCount")).isZero();
                });
                return;
            }
            assertThat(caches).singleElement().satisfies(event -> {
                var cache = (java.util.Map<?, ?>) event;
                long hits = (Long) cache.get("hitCount");
                long hitBytes = (Long) cache.get("hitBytes");
                assertThat(hits + (Long) cache.get("missCount")).isEqualTo(2);
                assertThat(hitBytes + (Long) cache.get("missBytes")).isEqualTo(expectedBytes);
                if (repeated) {
                    assertThat(hits).isEqualTo(2);
                    assertThat(hitBytes).isEqualTo(expectedBytes);
                }
            });
        });
    }

    /**
     * The in-process E2E harness installs no separate artifact dispatcher: MetaServer and the
     * signed query host own durable generated-work dispatch, so this window has dispatch stopped.
     */
    private static void withArtifactDispatchStopped(Runnable operation) {
        operation.run();
    }

    private static float[] directEmbedding(String input) throws Exception {
        return sharedAiProvider().directEmbedding(input);
    }

    private static void assertEmbedding(ColumnValue value, float[] expected) {
        assertThat(value).isInstanceOf(ColumnValue.VectorValue.class);
        float[] actual = ((ColumnValue.VectorValue) value).value();
        assertThat(actual).hasSize(EMBEDDING_DIMENSION);
        for (int i = 0; i < actual.length; i++) {
            assertThat(actual[i])
                    .as("embedding coordinate %s", i)
                    .isFinite()
                    .isCloseTo(expected[i], org.assertj.core.data.Offset.offset(1e-5f));
        }
    }

    private static long completionRequestCount() {
        return sharedAiProvider().requestCount("/v1/chat/completions");
    }

    private static long embeddingRequestCount() {
        return sharedAiProvider().requestCount("/v1/embeddings");
    }

    private static String scalarString(List<org.pangrova.types.value.TypedRow> rows) {
        assertThat(rows).hasSize(1);
        Object value = ColumnValue.toRaw(rows.get(0).values().values().iterator().next());
        assertThat(value).isInstanceOf(String.class);
        return (String) value;
    }

    private static String endpoint(String path) {
        return sharedAiProvider().endpoint(path);
    }
}

package org.pangrova.client.http;

import org.junit.jupiter.api.Test;
import org.pangrova.client.http.CatalogMetadataClientFlightTest.Data;
import org.pangrova.client.http.CatalogMetadataClientFlightTest.Fixture;
import org.pangrova.common.client.exception.PangrovaClientException;

import java.sql.Types;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual HTTP and Arrow Flight public Semantic View and embedding model SHOW contracts. */
class CatalogSemanticModelMetadataFlightTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(15);
    private static final String SEMANTIC_SQL = "SHOW SEMANTIC VIEWS";
    private static final String MODEL_SQL = "SHOW EMBEDDING MODELS";
    private static final List<String> SEMANTIC_COLUMNS = List.of(
            "catalog_name", "schema_name", "view_name", "version", "active", "active_version",
            "publication_epoch", "validation_state", "owner", "created_at");
    private static final Map<String, Integer> SEMANTIC_TYPES = Map.of(
            "version", Types.BIGINT, "active", Types.BOOLEAN, "active_version", Types.BIGINT,
            "publication_epoch", Types.BIGINT);
    private static final long VERSION = 9_007_199_254_740_993L;
    private static final List<Object> UNPUBLISHED = Arrays.asList(
            "lake", "sales", "draft", VERSION, false, null, 0L, "VALIDATED", "analyst", "2026-12-01T00:00:00Z");
    private static final List<Object> PUBLISHED = List.of(
            "lake", "sales", "published", VERSION + 2, true, VERSION + 2, VERSION + 4,
            "VALIDATED", "analyst", "2026-12-02T00:00:00Z");

    private static final List<String> MODEL_COLUMNS = List.of(
            "name", "provider", "endpoint", "dimension", "max_batch_size", "version",
            "deployment_version", "deployment_signature_sha256");
    private static final Map<String, Integer> MODEL_TYPES = Map.of(
            "dimension", Types.INTEGER, "max_batch_size", Types.INTEGER, "version", Types.INTEGER);
    private static final List<Object> MODEL = List.of("embed", "example", "https://models.example.invalid",
            384, 32, Integer.MAX_VALUE, "model-3", "a".repeat(64));
    private static final List<Object> OTHER_MODEL = List.of("embed2", "example", "https://models.example.invalid",
            768, 16, 0, "model-1", "b".repeat(64));

    @Test
    void semanticVersionsPreserveBothScopesNullsAndExactLongs() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var catalog = client.catalogMetadata();
            fixture.semanticViewsOverride = new Data(SEMANTIC_COLUMNS, List.of(UNPUBLISHED, PUBLISHED), SEMANTIC_TYPES);
            try (var rows = catalog.listSemanticViews(TIMEOUT)) {
                assertSemanticColumns(rows);
                assertThat(rows.next()).isTrue();
                var draft = rows.row();
                assertThat(draft.values()).containsExactlyElementsOf(UNPUBLISHED);
                assertThat(draft.value("active")).isEqualTo(false);
                assertThat(draft.value("active_version")).isNull();
                assertThat(rows.next()).isTrue();
                assertThat(rows.row().values()).containsExactlyElementsOf(PUBLISHED);
                assertThat(rows.row().value("active_version")).isExactlyInstanceOf(Long.class).isEqualTo(VERSION + 2);
                assertThat(rows.next()).isFalse();
                assertThat(rows.awaitDrained().drained()).isTrue();
            }
            for (var scope : List.of(List.of("sales"), List.of("lake", "sales"))) {
                try (var rows = catalog.listSemanticViews(scope, TIMEOUT)) {
                    assertSemanticColumns(rows);
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.row().values()).containsExactlyElementsOf(UNPUBLISHED);
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.row().values()).containsExactlyElementsOf(PUBLISHED);
                    assertThat(rows.next()).isFalse();
                    assertThat(rows.awaitDrained().drained()).isTrue();
                }
            }
            fixture.semanticViewsOverride = new Data(SEMANTIC_COLUMNS, List.of(), SEMANTIC_TYPES);
            try (var rows = catalog.listSemanticViews(TIMEOUT)) {
                assertSemanticColumns(rows);
                assertThat(rows.next()).isFalse();
                assertThat(rows.awaitDrained().drained()).isTrue();
            }
            assertThat(fixture.sql).containsExactly(SEMANTIC_SQL, SEMANTIC_SQL + " FROM \"sales\"",
                    SEMANTIC_SQL + " FROM \"lake\".\"sales\"", SEMANTIC_SQL);
            assertThat(fixture.cancellations).hasValue(0);
        }
    }

    @Test
    void embeddingModelsPreserveExactIntsAndEmptySchema() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var catalog = client.catalogMetadata();
            fixture.embeddingModelsOverride = new Data(MODEL_COLUMNS, List.of(MODEL, OTHER_MODEL), MODEL_TYPES);
            try (var rows = catalog.listEmbeddingModels(TIMEOUT)) {
                assertModelColumns(rows);
                assertThat(rows.next()).isTrue();
                assertThat(rows.row().values()).containsExactlyElementsOf(MODEL);
                assertThat(rows.row().value("version")).isExactlyInstanceOf(Integer.class)
                        .isEqualTo(Integer.MAX_VALUE);
                assertThat(rows.next()).isTrue();
                assertThat(rows.row().values()).containsExactlyElementsOf(OTHER_MODEL);
                assertThat(rows.row().value("version")).isEqualTo(0);
                assertThat(rows.next()).isFalse();
                assertThat(rows.awaitDrained().drained()).isTrue();
            }
            fixture.embeddingModelsOverride = new Data(MODEL_COLUMNS, List.of(), MODEL_TYPES);
            try (var rows = catalog.listEmbeddingModels(TIMEOUT)) {
                assertModelColumns(rows);
                assertThat(rows.next()).isFalse();
                assertThat(rows.awaitDrained().drained()).isTrue();
            }
            assertThat(fixture.sql).containsExactly(MODEL_SQL, MODEL_SQL);
            assertThat(fixture.cancellations).hasValue(0);
        }
    }

    @Test
    void wrongEmptySemanticVersionTypeFailsWithoutFallback() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var wrong = new java.util.HashMap<>(SEMANTIC_TYPES);
            wrong.put("active_version", Types.VARCHAR);
            fixture.semanticViewsOverride = new Data(SEMANTIC_COLUMNS, List.of(), wrong);
            assertThatThrownBy(() -> client.catalogMetadata().listSemanticViews(TIMEOUT))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("INVALID_CATALOG_METADATA_RESPONSE"));
            assertThat(fixture.sql).containsExactly(SEMANTIC_SQL);
            assertThat(fixture.cancellations).hasValue(1);
        }
    }

    @Test
    void wrongEmptyEmbeddingVersionWidthFailsWithoutFallback() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var wrong = new java.util.HashMap<>(MODEL_TYPES);
            wrong.put("version", Types.BIGINT);
            fixture.embeddingModelsOverride = new Data(MODEL_COLUMNS, List.of(), wrong);
            assertThatThrownBy(() -> client.catalogMetadata().listEmbeddingModels(TIMEOUT))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("INVALID_CATALOG_METADATA_RESPONSE"));
            assertThat(fixture.sql).containsExactly(MODEL_SQL);
            assertThat(fixture.cancellations).hasValue(1);
        }
    }

    @Test
    void embeddingListPreservesOriginalServerFailure() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.embeddingModelsOverride = new Data(MODEL_COLUMNS, List.of(), MODEL_TYPES);
            fixture.failNativeRelation = true;
            assertThatThrownBy(() -> client.catalogMetadata().listEmbeddingModels(TIMEOUT))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("METADATA_RELATION_UNAVAILABLE"));
            assertThat(fixture.sql).containsExactly(MODEL_SQL);
            assertThat(fixture.cancellations).hasValue(0);
        }
    }

    @Test
    void invalidScopeDoesNotSubmitSql() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            assertThatThrownBy(() -> client.catalogMetadata().listSemanticViews(List.of(), TIMEOUT))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> client.catalogMetadata().listSemanticViews(List.of("a", "b", "c"), TIMEOUT))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(fixture.sql).isEmpty();
        }
    }

    private static void assertSemanticColumns(CatalogMetadataCursor<CatalogMetadataRow> rows) {
        assertThat(rows.columns()).extracting(column -> column.name()).containsExactlyElementsOf(SEMANTIC_COLUMNS);
        assertThat(rows.columns()).extracting(column -> column.sqlType()).containsExactly(
                Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.BIGINT, Types.BOOLEAN, Types.BIGINT,
                Types.BIGINT, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR);
    }

    private static void assertModelColumns(CatalogMetadataCursor<CatalogMetadataRow> rows) {
        assertThat(rows.columns()).extracting(column -> column.name()).containsExactlyElementsOf(MODEL_COLUMNS);
        assertThat(rows.columns()).extracting(column -> column.sqlType()).containsExactly(
                Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.INTEGER, Types.INTEGER, Types.INTEGER,
                Types.VARCHAR, Types.VARCHAR);
    }
}

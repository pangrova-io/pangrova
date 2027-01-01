package org.pangrova.client.http;

import org.junit.jupiter.api.Test;
import org.pangrova.client.http.CatalogMetadataClientFlightTest.Data;
import org.pangrova.client.http.CatalogMetadataClientFlightTest.Fixture;
import org.pangrova.common.client.exception.PangrovaClientException;

import java.sql.Types;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CatalogMaterializationMetadataFlightTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    @Test
    void actualMaterializationStatusRetainsAllTypedColumnsAndUnpublishedNulls() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            var metadata = client.catalogMetadata();
            try (var statuses = metadata.listMaterializations(TIMEOUT)) {
                assertThat(statuses.columns()).extracting(column -> column.name()).containsExactly(
                        "name", "tenant_id", "kind", "state", "object_revision", "definition_revision", "definer",
                        "security_mode", "requested_refresh_mode", "requested_incremental_strategy",
                        "active_attempt_id",
                        "active_attempt_state", "active_attempt_trigger", "effective_refresh_kind",
                        "active_attempt_definition_revision", "active_attempt_base_object_revision",
                        "active_attempt_matches_current_revision", "published_generation",
                        "published_definition_revision", "published_refresh_kind", "published_table", "published_at",
                        "published_readable", "source_freshness", "source_observed_at", "schedule_state",
                        "schedule_version", "target_lag", "next_due_at", "last_success_at", "consecutive_failures",
                        "created_at", "updated_at");
                assertThat(statuses.columns()).extracting(column -> column.sqlType()).containsExactly(
                        Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.BIGINT, Types.BIGINT,
                        Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR,
                        Types.VARCHAR, Types.VARCHAR, Types.BIGINT, Types.BIGINT, Types.BOOLEAN, Types.VARCHAR,
                        Types.BIGINT, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.BOOLEAN, Types.VARCHAR,
                        Types.VARCHAR, Types.VARCHAR, Types.BIGINT, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR,
                        Types.INTEGER, Types.VARCHAR, Types.VARCHAR);
                assertThat(statuses.next()).isTrue();
                var published = statuses.row();
                assertThat(published.value("name")).isEqualTo("lake.raw.rollup");
                assertThat(published.value("kind")).isEqualTo("MATERIALIZED_VIEW");
                assertThat(published.value("object_revision")).isEqualTo(9007199254740993L);
                assertThat(published.value("definition_revision")).isEqualTo(3L);
                assertThat(published.value("active_attempt_definition_revision")).isEqualTo(3L);
                assertThat(published.value("active_attempt_base_object_revision")).isEqualTo(9007199254740992L);
                assertThat(published.value("active_attempt_matches_current_revision")).isEqualTo(true);
                assertThat(published.value("published_generation")).isEqualTo("generation-id");
                assertThat(published.value("published_definition_revision")).isEqualTo(2L);
                assertThat(published.value("published_readable")).isEqualTo(true);
                assertThat(published.value("source_freshness")).isEqualTo("NOT_OBSERVED");
                assertThat(published.value("source_observed_at")).isNull();
                assertThat(published.value("schedule_version")).isEqualTo(7L);
                assertThat(published.value("consecutive_failures")).isEqualTo(1);
                assertThat(statuses.next()).isTrue();
                var notPublished = statuses.row();
                assertThat(notPublished.value("name")).isEqualTo("lake.raw.pending");
                assertThat(notPublished.value("kind")).isEqualTo("DYNAMIC_TABLE");
                assertThat(notPublished.value("requested_incremental_strategy")).isNull();
                assertThat(notPublished.value("active_attempt_id")).isNull();
                assertThat(notPublished.value("active_attempt_definition_revision")).isNull();
                assertThat(notPublished.value("active_attempt_base_object_revision")).isNull();
                assertThat(notPublished.value("active_attempt_matches_current_revision")).isNull();
                assertThat(notPublished.value("published_generation")).isNull();
                assertThat(notPublished.value("published_definition_revision")).isNull();
                assertThat(notPublished.value("published_at")).isNull();
                assertThat(notPublished.value("published_readable")).isEqualTo(false);
                assertThat(notPublished.value("source_freshness")).isEqualTo("NOT_OBSERVED");
                assertThat(notPublished.value("source_observed_at")).isNull();
                assertThat(notPublished.value("next_due_at")).isNull();
                assertThat(notPublished.value("last_success_at")).isNull();
                assertThat(notPublished.value("consecutive_failures")).isEqualTo(0);
                assertThat(statuses.next()).isFalse();
                assertThat(statuses.awaitDrained().drained()).isTrue();
                assertThat(published.value("object_revision")).isEqualTo(9007199254740993L);
            }
            fixture.emptyMaterializations = true;
            try (var empty = metadata.listMaterializations(TIMEOUT)) {
                assertThat(empty.columns()).hasSize(33);
                assertThat(empty.columns().get(4).sqlType()).isEqualTo(Types.BIGINT);
                assertThat(empty.columns().get(16).sqlType()).isEqualTo(Types.BOOLEAN);
                assertThat(empty.columns().get(30).sqlType()).isEqualTo(Types.INTEGER);
                assertThat(empty.next()).isFalse();
                assertThat(empty.awaitDrained().drained()).isTrue();
            }
            assertThat(fixture.sql).containsExactly("SHOW MATERIALIZATIONS", "SHOW MATERIALIZATIONS");
            assertThat(fixture.overlappingSubmissions).hasValue(0);
            assertThat(fixture.cancellations).hasValue(0);
        }
    }

    @Test
    void materializationStatusRejectsIncorrectColumnNameWithoutFallback() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.wrongMaterializationName = true;
            assertThatThrownBy(() -> client.catalogMetadata().listMaterializations(TIMEOUT))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("INVALID_CATALOG_METADATA_RESPONSE"));
            assertThat(fixture.sql).containsExactly("SHOW MATERIALIZATIONS");
            assertThat(fixture.cancellations).hasValue(1);
        }
    }

    @Test
    void materializationStatusRejectsAnEmptyTextRevisionSchemaWithoutCoercion() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.emptyMaterializations = true;
            fixture.wrongMaterializationRevision = true;
            assertThatThrownBy(() -> client.catalogMetadata().listMaterializations(TIMEOUT))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("INVALID_CATALOG_METADATA_RESPONSE"));
            assertThat(fixture.sql).containsExactly("SHOW MATERIALIZATIONS");
            assertThat(fixture.cancellations).hasValue(1);
        }
    }

    @Test
    void materializationStatusPreservesAnActualFailedQueryWithoutFallback() throws Exception {
        try (var fixture = new Fixture(); var client = fixture.client()) {
            fixture.failNativeRelation = true;
            assertThatThrownBy(() -> client.catalogMetadata().listMaterializations(TIMEOUT))
                    .isInstanceOfSatisfying(PangrovaClientException.class,
                            failure -> assertThat(failure.errorCode()).isEqualTo("METADATA_RELATION_UNAVAILABLE"));
            assertThat(fixture.sql).containsExactly("SHOW MATERIALIZATIONS");
            assertThat(fixture.cancellations).hasValue(0);
        }
    }

    static Data materializations(boolean emptyMaterializations, boolean wrongMaterializationName) {
        var columns = List.of(wrongMaterializationName ? "incorrect_name" : "name", "tenant_id", "kind", "state",
                "object_revision", "definition_revision", "definer", "security_mode", "requested_refresh_mode",
                "requested_incremental_strategy", "active_attempt_id", "active_attempt_state",
                "active_attempt_trigger", "effective_refresh_kind", "active_attempt_definition_revision",
                "active_attempt_base_object_revision", "active_attempt_matches_current_revision",
                "published_generation", "published_definition_revision", "published_refresh_kind",
                "published_table", "published_at", "published_readable", "source_freshness", "source_observed_at",
                "schedule_state", "schedule_version", "target_lag", "next_due_at", "last_success_at",
                "consecutive_failures", "created_at", "updated_at");
        return new Data(columns, emptyMaterializations ? List.of() : List.of(
                java.util.Arrays.asList("lake.raw.rollup", "tenant-a", "MATERIALIZED_VIEW", "ACTIVE",
                        9007199254740993L, 3L, "alice", "DEFINER", "INCREMENTAL", "AUTO", "attempt-id", "RUNNING",
                        "SCHEDULED", "FULL", 3L, 9007199254740992L, true, "generation-id", 2L, "FULL",
                        "lake.internal.generation", "2026-12-01T00:01:00Z", true, "NOT_OBSERVED", null,
                        "ACTIVE", 7L, "PT5M", "2026-12-01T00:06:00Z", "2026-12-01T00:01:00Z", 1,
                        "2026-12-01T00:00:00Z", "2026-12-01T00:01:00Z"),
                java.util.Arrays.asList("lake.raw.pending", "tenant-a", "DYNAMIC_TABLE", "CREATING",
                        1L, 1L, "alice", "DEFINER", "FULL", null, null, null, null, null, null, null, null,
                        null, null, null, null, null, false, "NOT_OBSERVED", null, "DISABLED", 1L, null, null,
                        null, 0, "2026-12-01T00:00:00Z", "2026-12-01T00:00:00Z")));
    }

}

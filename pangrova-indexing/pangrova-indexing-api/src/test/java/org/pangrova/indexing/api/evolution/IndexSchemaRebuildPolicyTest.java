package org.pangrova.indexing.api.evolution;

import org.junit.jupiter.api.Test;
import org.pangrova.indexing.api.enums.IndexState;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class IndexSchemaRebuildPolicyTest {
    private static final String CURRENT = "v2:" + "a".repeat(64);

    @Test
    void allDurableSchemaFenceReasonsRequireExplicitRebuildEvenWithAnIntactFingerprint() {
        for (String reason : List.of(
                "schema_change_pending", "schema_change_peer_scope", "schema_evolution",
                "schema_identity_unverified", "source_table_missing", "indexed_column_missing",
                "source_schema_unverifiable", "source_schema_mismatch", "source_schema_fingerprint_required",
                "source_schema_fingerprint_v2_required", "schema_operation_outcome_unknown",
                "scalar_value_contract_unqualified")) {
            assertThat(IndexSchemaRebuildPolicy.requiresExplicitRebuild(IndexState.STALE, reason, CURRENT))
                    .as(reason).isTrue();
        }
    }

    @Test
    void legacyStaleRowsCannotBeAutomaticallyReboundButDataMaintenanceRemainsEligible() {
        assertThat(IndexSchemaRebuildPolicy.requiresExplicitRebuild(IndexState.STALE, "data-change", null))
                .isTrue();
        assertThat(IndexSchemaRebuildPolicy.requiresExplicitRebuild(IndexState.STALE, "data-change", "a".repeat(64)))
                .isTrue();
        assertThat(IndexSchemaRebuildPolicy.requiresExplicitRebuild(IndexState.STALE, null, CURRENT))
                .isFalse();
        assertThat(IndexSchemaRebuildPolicy.requiresExplicitRebuild(IndexState.STALE, "source_delete_commit", CURRENT))
                .isFalse();
        assertThat(IndexSchemaRebuildPolicy.requiresExplicitRebuild(IndexState.STALE,
                "native_publication_coverage_invalid", CURRENT)).isFalse();
        assertThat(IndexSchemaRebuildPolicy.requiresExplicitRebuild(IndexState.READY, "schema_evolution", CURRENT))
                .isFalse();
    }
}

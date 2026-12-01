package org.pangrova.indexing.api.evolution;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.enums.IndexState;

import java.util.Set;

/** Schema-identity and value-contract fences cannot be discharged by automatic data maintenance. */
@Experimental
public final class IndexSchemaRebuildPolicy {

    public static final String CHANGE_PENDING = "schema_change_pending";
    public static final String CHANGE_PEER_SCOPE = "schema_change_peer_scope";
    public static final String EVOLUTION = "schema_evolution";
    public static final String IDENTITY_UNVERIFIED = "schema_identity_unverified";
    public static final String TABLE_MISSING = "source_table_missing";
    public static final String COLUMN_MISSING = "indexed_column_missing";
    public static final String SCHEMA_UNVERIFIABLE = "source_schema_unverifiable";
    public static final String SCHEMA_MISMATCH = "source_schema_mismatch";
    public static final String FINGERPRINT_V2_REQUIRED = "source_schema_fingerprint_v2_required";
    public static final String VALUE_CONTRACT_UNQUALIFIED = "scalar_value_contract_unqualified";
    public static final String SOURCE_INCARNATION_UNVERIFIED = "source_incarnation_unverified";

    // Include historical persisted reasons from the write-ahead journal migrations.
    private static final Set<String> EXPLICIT_REBUILD_REASONS = Set.of(
            CHANGE_PENDING, CHANGE_PEER_SCOPE, EVOLUTION, IDENTITY_UNVERIFIED,
            TABLE_MISSING, COLUMN_MISSING, SCHEMA_UNVERIFIABLE, SCHEMA_MISMATCH,
            FINGERPRINT_V2_REQUIRED, VALUE_CONTRACT_UNQUALIFIED, SOURCE_INCARNATION_UNVERIFIED,
            "source_schema_fingerprint_required", "schema_operation_outcome_unknown");

    private IndexSchemaRebuildPolicy() {}

    /** True when a stale descriptor must be rebound through explicit authorized DDL. */
    public static boolean requiresExplicitRebuild(IndexDescriptor descriptor) {
        return requiresExplicitRebuild(descriptor.state(), descriptor.staleReason(),
                descriptor.sourceSchemaFingerprint());
    }

    /** Evaluates the exact persisted descriptor fields while the reservation fence is held. */
    public static boolean requiresExplicitRebuild(IndexState state, String staleReason, String schemaFingerprint) {
        return state == IndexState.STALE && (!IndexSchemaFingerprint.isCurrent(schemaFingerprint)
                || (staleReason != null && EXPLICIT_REBUILD_REASONS.contains(staleReason)));
    }
}

package org.pangrova.coordinator.query.execution;

import org.pangrova.connector.api.enums.DeleteMutationMode;
import org.pangrova.connector.api.enums.MergeMutationMode;
import org.pangrova.coordinator.query.statement.OriginalRealtimeEventCreate;
import static org.pangrova.common.validation.Preconditions.checkNotNull;

/**
 * Carries DML operation metadata through the dispatch chain so that
 * {@code QueryDispatcher} can build a WRITE task request
 * with the correct {@code WriteConfig} for native workers.
 *
 * <p>Extracted from {@code LogicalTableModify} before Substrait conversion
 * strips the DML operation type from the plan.</p>
 *
 * @param targetTable structured catalog, schema and table identity
 * @param writeMode   canonical DML mode: INSERT, OVERWRITE, UPDATE, DELETE, or MERGE
 * @param partitionSpec canonical static partition bindings encoded as {@code name=value}
 */
public record DmlWriteContext(
        org.pangrova.connector.api.metadata.table.QualifiedTableName targetTable,
        String writeMode,
        java.util.List<String> partitionSpec,
        java.util.Optional<WritePolicyObservation> policyObservation, DeleteMutationMode deleteMutationMode,
        MergeMutationMode mergeMutationMode, java.util.Optional<OriginalRealtimeEventCreate> realtimeCreate) {

    public DmlWriteContext(org.pangrova.connector.api.metadata.table.QualifiedTableName targetTable, String writeMode,
            java.util.List<String> partitionSpec, java.util.Optional<WritePolicyObservation> policyObservation,
            DeleteMutationMode deleteMutationMode, MergeMutationMode mergeMutationMode) {
        this(targetTable, writeMode, partitionSpec, policyObservation, deleteMutationMode, mergeMutationMode,
                java.util.Optional.empty());
    }

    DmlWriteContext withRealtimeCreate(OriginalRealtimeEventCreate admission) {
        if (realtimeCreate.isPresent()) {
            throw new IllegalStateException("Realtime CREATE write context is already bound");
        }
        return new DmlWriteContext(targetTable, writeMode, partitionSpec, policyObservation,
                deleteMutationMode, mergeMutationMode, java.util.Optional.of(admission));
    }

    public DmlWriteContext(org.pangrova.connector.api.metadata.table.QualifiedTableName targetTable, String writeMode,
            java.util.List<String> partitionSpec, java.util.Optional<WritePolicyObservation> policyObservation) {
        this(targetTable, writeMode, partitionSpec, policyObservation, DeleteMutationMode.COPY_ON_WRITE,
                MergeMutationMode.COPY_ON_WRITE);
    }

    public DmlWriteContext(org.pangrova.connector.api.metadata.table.QualifiedTableName targetTable, String writeMode,
            java.util.List<String> partitionSpec, java.util.Optional<WritePolicyObservation> policyObservation,
            DeleteMutationMode deleteMutationMode) {
        this(targetTable, writeMode, partitionSpec, policyObservation, deleteMutationMode,
                MergeMutationMode.COPY_ON_WRITE);
    }

    public DmlWriteContext {
        checkNotNull(targetTable, "targetTable");
        for (String component : new String[] {targetTable.catalog(), targetTable.schema(), targetTable.table()}) {
            if (component == null || component.isBlank()) {
                throw new IllegalArgumentException("Distributed write target requires nonblank catalog.schema.table");
            }
        }
        checkNotNull(writeMode, "writeMode");
        switch (writeMode) {
            case "INSERT", "OVERWRITE", "UPDATE", "DELETE", "MERGE" -> { }
            default -> throw new IllegalArgumentException(
                    "Unsupported distributed write mode: " + writeMode);
        }
        partitionSpec = java.util.List.copyOf(partitionSpec);
        policyObservation = java.util.Objects.requireNonNull(policyObservation, "policyObservation");
        realtimeCreate = java.util.Objects.requireNonNull(realtimeCreate, "realtimeCreate");
        deleteMutationMode = java.util.Objects.requireNonNull(deleteMutationMode, "deleteMutationMode");
        mergeMutationMode = java.util.Objects.requireNonNull(mergeMutationMode, "mergeMutationMode");
        if (mergeMutationMode == MergeMutationMode.ORDERED_ACTIONS && !"MERGE".equals(writeMode)) {
            throw new IllegalArgumentException("Ordered-action mutation requires the original MERGE mode");
        }
        if (deleteMutationMode == DeleteMutationMode.MATCHED_ROWS && !"DELETE".equals(writeMode)) {
            throw new IllegalArgumentException("Matched-row mutation requires the original DELETE mode");
        }
    }
}

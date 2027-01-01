package org.pangrova.connector.api.metadata.table;

import org.pangrova.connector.api.enums.DeleteMutationMode;
import org.pangrova.connector.api.enums.MergeMutationMode;
import org.pangrova.common.api.annotation.Experimental;

/**
 * Marker interface for connector-specific table handle.
 *
 * <p>Each connector implementation provides its own class implementing this interface
 * to represent a reference to a table in the underlying data source. The handle is
 * opaque to the engine and only meaningful to the connector that created it.</p>
 */
@Experimental
public interface ConnectorTableHandle {
    /** Protected logical identity on an admitted stable-row scan, separate from the physical file address. */
    String STABLE_ROW_ID = "$pangrova$stable_row_id";

    /** Whether this exact publication can serve a logical media selection without exposing physical addresses. */
    default boolean supportsBlobWindow(String column, long stableRowId) {
        return false;
    }

    /**
     * Physical snapshot used by a generated-value producer when the selected source identity
     * also covers a managed metadata receipt. The connector must verify this exact selection
     * before exposing the producer identity. Ordinary handles already use the physical identity.
     */
    default java.util.Optional<String> generatedSnapshotIdentity(ConnectorReadSelection selected) {
        return java.util.Optional.empty();
    }

    /** A protected INSERT requires a bounded original Arrow producer for this exact table definition. */
    default java.util.Optional<NativeOriginalInputLimits> sqlOriginalInputLimits() {
        return java.util.Optional.empty();
    }

    /**
     * Returns a new handle pinned to the specified snapshot for time-travel queries.
     *
     * <p>Connectors that support snapshot-based time travel (e.g. Iceberg, Paimon)
     * override this method to return a handle that scans at the given snapshot.
     * The default returns {@code this} unchanged for connectors without time travel.</p>
     *
     * @param snapshotToken opaque connector snapshot token to pin the scan to
     * @return a new handle for time-travel, or this handle if unsupported
     */
    default ConnectorTableHandle withTimeTravelSnapshot(String snapshotToken) {
        return this;
    }

    /**
     * Returns a new handle that reads only rows appended inside a snapshot range.
     *
     * <p>Only connectors that can serve an incremental change set implement this
     * method. The default fails closed so a planner mistake can never silently
     * turn an incremental refresh into a full scan.</p>
     *
     * @param range inclusive append-only snapshot range
     * @return a handle bound to the incremental range
     */
    default ConnectorTableHandle withIncrementalRange(SnapshotRange range) {
        throw new UnsupportedOperationException(
                getClass().getName() + " does not support incremental range reads");
    }

    /**
     * Returns the incremental range bound to this handle.
     *
     * @return bound range, or empty for ordinary reads
     */
    default java.util.Optional<SnapshotRange> incrementalRange() {
        return java.util.Optional.empty();
    }

    /**
     * Returns the partition key column names for this table.
     *
     * <p>Used by the coordinator's copy-on-write DELETE path to perform
     * per-partition overwrites, ensuring that partitions with all rows
     * deleted are correctly emptied rather than left untouched.</p>
     *
     * @return partition key column names, empty list if not partitioned
     */
    default java.util.List<String> partitionKeys() {
        return java.util.List.of();
    }

    /**
     * Returns the format identity captured when this handle was created.
     *
     * <p>Advisory only: a write or maintenance operation must re-check the live
     * identity through the metadata SPI before acting, because the name may have
     * been dropped and recreated since planning.</p>
     */
    default java.util.Optional<TableIdentity> tableIdentity() {
        return java.util.Optional.empty();
    }

    /**
     * Returns the table format version the connector captured for this handle.
     *
     * <p>Empty means the format does not declare a version; callers must never
     * substitute a default version.</p>
     */
    default java.util.OptionalInt declaredFormatVersion() {
        return java.util.OptionalInt.empty();
    }

    /**
     * Returns the format-assigned identifier of the schema this handle captured.
     *
     * <p>Empty means the format does not assign one; callers must never substitute a
     * placeholder identifier for a schema the connector cannot prove.</p>
     */
    default java.util.OptionalInt declaredSchemaId() {
        return java.util.OptionalInt.empty();
    }

    /**
     * Returns the format-assigned identifier of the default partition spec this handle captured.
     *
     * <p>Empty means the format does not assign one; callers must never substitute a
     * placeholder identifier for a spec the connector cannot prove.</p>
     */
    default java.util.OptionalInt declaredPartitionSpecId() {
        return java.util.OptionalInt.empty();
    }

    /** Returns the format-assigned fields of the default partition spec; empty when unproven. */
    default java.util.List<DeclaredPartitionField> declaredPartitionFields() {
        return java.util.List.of();
    }

    /**
     * Returns the location of the metadata file of the exact metadata this handle captured.
     *
     * <p>Empty means the connector cannot prove which metadata file its declaration came from.
     * Callers must never substitute the table root, and must never re-read a newer metadata file
     * than the one the captured schema, spec and identity belong to.</p>
     */
    default java.util.Optional<String> declaredMetadataLocation() {
        return java.util.Optional.empty();
    }

    /**
     * Returns the format's own metadata document for the exact metadata this handle captured.
     *
     * <p>The document is the format's native serialization, not a Pangrova projection: a consumer that
     * speaks the format's protocol must be able to parse it with the format's own parser. Empty means
     * the connector cannot publish one; callers must never synthesize a document for such a table.</p>
     */
    default java.util.Optional<String> declaredFormatMetadataJson() {
        return java.util.Optional.empty();
    }

    /** Row mutations must preserve logical row IDs even when the physical file changes. */
    default boolean requiresStableRowIdentity() { return false; }

    /** Whether this exact snapshot can return protected rows by stable logical identity. */
    default boolean supportsStableRowTake() { return false; }

    /** Updates are bound to authenticated logical row IDs from the exact selected snapshot. */
    default boolean supportsStableRowUpdate() { return false; }

    /** Matched rows are the complete physical previous rows selected by the protected predicate. */
    default DeleteMutationMode plannedDeleteMode() { return DeleteMutationMode.COPY_ON_WRITE; }

    default MergeMutationMode mergeMutationMode() { return MergeMutationMode.COPY_ON_WRITE; }

    /** Exact row identity columns for the ordered-action contract, never inferred from names. */
    default java.util.List<String> mutationKeyColumns() { return java.util.List.of(); }

    /** Returns capabilities declared by the handle; undeclared means unsupported. */
    default TableCapabilities capabilities() {
        return TableCapabilities.UNSUPPORTED;
    }
}

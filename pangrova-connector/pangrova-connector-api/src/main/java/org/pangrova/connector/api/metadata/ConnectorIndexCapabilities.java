package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.index.FileSystemAccessor;
import org.pangrova.connector.api.index.NativeIndexCapability;
import org.pangrova.connector.api.index.NativeIndexEvaluator;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;

import java.util.List;
import java.util.Optional;

/**
 * Consolidates all index-related capabilities a connector may provide.
 *
 * <p>Connectors that support Pangrova's independent indexing layer implement
 * this interface and return it from
 * {@link ConnectorIndexMetadata#getScopedIndexSupport}.</p>
 *
 * <p>All methods have safe defaults so connectors can implement only what
 * they support.</p>
 */
@Experimental
public interface ConnectorIndexCapabilities {

    /** Returns the file system accessor for reading data files and writing index files. */
    default Optional<FileSystemAccessor> getFileSystemAccessor() {
        return Optional.empty();
    }

    /**
     * Returns a reader restricted to the requested files of the selected immutable
     * table snapshot and schema. Complete membership and file facts must be
     * verified before admitting any reader. No catalog-wide fallback is allowed.
     */
    default Optional<ColumnValueReader> getColumnValueReader(
            ConnectorReadSelection source, List<SnapshotDataFile> requestedFiles) {
        return Optional.empty();
    }

    /**
     * Returns the complete physical file inventory of this exact selected scalar
     * source, after validating its immutable source identity. Empty optional
     * means unsupported; a present empty list means proven empty inventory.
     */
    default Optional<List<SnapshotDataFile>> selectedScalarFiles(ConnectorReadSelection source) {
        return Optional.empty();
    }

    /**
     * Revalidates the exact selected complete read and its connector-captured physical owner.
     * Unknown or unsupported owner evidence is not inferred from another snapshot or table name.
     */
    default Optional<PhysicalSourceOwner> validateSelectedSourceOwner(ConnectorReadSelection source) {
        return Optional.empty();
    }

    /**
     * Whether the selected scalar reader indexes immutable physical file values,
     * independent of snapshot visibility. Exact file membership and source
     * ownership still have to be proven before any mapping is reused.
     */
    default boolean hasVisibilityIndependentScalarValues(ConnectorReadSelection source) {
        return false;
    }

    /**
     * Proves that the retained physical scalar files have the same value contract
     * in both exact selected sources. The caller separately proves complete
     * forward inventory and generation coverage. Unknown semantics deny reuse.
     */
    default boolean canReuseScalarMappingValues(ConnectorReadSelection prior, ConnectorReadSelection target,
            List<SnapshotDataFile> retainedFiles) {
        return false;
    }

    /**
     * Complete inventory-aware forward reuse. Existing connector pairwise
     * contracts remain conservative; formats with snapshot visibility metadata
     * can validate it against both complete inventories.
     */
    default boolean canReuseScalarMappingValues(ConnectorReadSelection prior, ConnectorReadSelection target,
            List<SnapshotDataFile> priorFiles, List<SnapshotDataFile> targetFiles,
            List<SnapshotDataFile> retainedFiles) {
        return canReuseScalarMappingValues(prior, target, retainedFiles);
    }

    /**
     * Stronger qualification for destructive source commits. The retained raw
     * values must be unchanged and the ordinary selected scan must preserve
     * snapshot row visibility. Connectors deny this unless explicitly proven.
     */
    default boolean canReuseScalarMappingValuesAfterDelete(ConnectorReadSelection prior,
            ConnectorReadSelection target, List<SnapshotDataFile> priorFiles,
            List<SnapshotDataFile> targetFiles, List<SnapshotDataFile> retainedFiles) {
        return false;
    }

    /** Returns native index capabilities declared by this connector (L1 layer). */
    default List<NativeIndexCapability> nativeIndexCapabilities() {
        return List.of();
    }

    /** Returns the native index evaluator for L1 evaluation, if supported. */
    default Optional<NativeIndexEvaluator> getNativeIndexEvaluator() {
        return Optional.empty();
    }

    /**
     * Returns snapshot-aware metadata for the given table, enabling
     * snapshot-diff incremental builds.
     *
     * @param schemaName schema name
     * @param tableName  table name
     * @return snapshot-aware metadata, or empty if not supported
     */
    default Optional<SnapshotAwareMetadata> getSnapshotAwareMetadata(
            String schemaName, String tableName) {
        return Optional.empty();
    }

    /**
     * Lists current data files for the given table.
     *
     * @param catalogName catalog name
     * @param schemaName  schema name
     * @param tableName   table name
     * @return list of data file paths; empty if not supported
     */
    default List<String> listDataFiles(
            String catalogName, String schemaName, String tableName) {
        return List.of();
    }

    /**
     * Returns the snapshot pin provider for managing snapshot lifecycle
     * during index builds and garbage collection.
     *
     * @return snapshot pin provider, or empty if the connector does not support pinning
     */
    default Optional<SnapshotPinProvider> getSnapshotPinProvider() {
        return Optional.empty();
    }
    /** Exact statistics of the admitted snapshot; never substitute the current head. */
    default List<org.pangrova.connector.api.index.statistics.DataFileStatistics> getFileStatistics(
            String catalog, String schema, String table, String snapshotId, List<String> paths) {
        return List.of();
    }

    /**
     * Statistics projected through this actual immutable query selection's schema.
     * The selected source, not the current table head, supplies the file inventory.
     * This differs from a commit event's explicitly historical snapshot schema.
     */
    default List<org.pangrova.connector.api.index.statistics.DataFileStatistics> getSelectedFileStatistics(
            ConnectorReadSelection source, List<String> paths) {
        return List.of();
    }

}

package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.index.FileSystemAccessor;
import org.pangrova.connector.api.index.NativeIndexCapability;
import org.pangrova.connector.api.index.NativeIndexEvaluator;
import org.pangrova.connector.api.index.SnapshotAwareMetadata;
import org.pangrova.connector.api.index.statistics.DataFileStatistics;

import java.util.List;
import java.util.Optional;

/**
 * Index-specific metadata operations for a connector.
 *
 * <p>Extracted from {@link ConnectorMetadata} per Interface Segregation Principle.
 * Connectors that do not support indexing need not implement these methods
 * beyond the default empty stubs.</p>
 */
@Experimental
public interface ConnectorIndexMetadata {

    /** The only index capability admitted by a current authenticated connector session. */
    default Optional<ConnectorIndexCapabilities> getScopedIndexSupport(ConnectorSession session) {
        return Optional.empty();
    }

    /** Returns the file system accessor for reading/writing index files. */
    default Optional<FileSystemAccessor> getFileSystemAccessor() {
        return Optional.empty();
    }

    /** Returns the native index evaluator for L1 format-level evaluation. */
    default Optional<NativeIndexEvaluator> getNativeIndexEvaluator() {
        return Optional.empty();
    }

    /** Returns native index capabilities declared by this connector. */
    default List<NativeIndexCapability> nativeIndexCapabilities() {
        return List.of();
    }

    /** Lists current data file paths for the given table. */
    default List<String> listDataFiles(String catalogName, String schemaName, String tableName) {
        return List.of();
    }

    /** Returns the consolidated index support interface. */
    default Optional<ConnectorIndexCapabilities> getIndexSupport() {
        return Optional.empty();
    }

    /** Returns snapshot-aware metadata for incremental indexing. */
    default Optional<SnapshotAwareMetadata> getSnapshotAwareMetadata(
            String schemaName, String tableName) {
        return Optional.empty();
    }

    /** Returns column-level statistics for the specified data files. */
    default List<DataFileStatistics> getFileStatistics(
            String catalogName, String schemaName, String tableName,
            List<String> dataFilePaths) {
        return List.of();
    }
    /**
     * Gets statistics for an accepted snapshot. Snapshot-aware connectors must
     * read that snapshot, not stamp its identity onto statistics from a newer read.
     * Callers validate returned snapshot evidence before persisting it.
     * An unversioned implementation cannot prove an accepted snapshot and must
     * not be used as a fallback.
     */
    default List<DataFileStatistics> getFileStatistics(
            String catalogName, String schemaName, String tableName, String snapshotId,
            List<String> dataFilePaths) {
        return List.of();
    }

}

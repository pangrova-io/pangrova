package org.pangrova.connector.api.metadata;

import org.pangrova.connector.api.enums.NativeDatasetSchemaProfile;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import java.util.Optional;
import java.util.OptionalLong;

/**
 * Marker interface for connector-specific output table handle.
 *
 * <p>Each connector implementation provides its own class implementing this interface
 * to represent a reference to a table being written to in the underlying data source.</p>
 */
@Experimental
public interface ConnectorOutputTableHandle {

    /**
     * A-COMMIT-01: the target table this handle writes to, if the handle carries it. Lets a
     * recovering coordinator record a structured, rehydratable identity in the write-commit
     * journal (instead of a lossy {@code toString()}), so the write can be re-driven after a crash.
     *
     * <p>Default empty; connector handles that know their table override this.</p>
     */
    default Optional<SchemaTableName> targetTable() {
        return Optional.empty();
    }

    /**
     * A-COMMIT-01: the distributed write mode this handle represents (connector-specific token,
     * e.g. INSERT/OVERWRITE/DELETE), or {@code "UNKNOWN"} if not carried. Used to reconstruct an
     * equivalent handle during crash recovery.
     */
    default String writeMode() {
        return "UNKNOWN";
    }

    /** This original allocation may be published only by its qualified host SDK runtime. */
    default boolean requiresOriginalSdkPublication() {
        return false;
    }

    /** Whether CDC row changes must be applied together in one ordered source range. */
    default boolean requiresSingleCdcRange() {
        return false;
    }

    /**
     * Snapshot captured when this write began, if the connector uses snapshot isolation.
     * Recovery must use this value rather than reconstructing from the live table snapshot.
     */
    default OptionalLong writeBaseSnapshotId() {
        return OptionalLong.empty();
    }

    /**
     * Connector-owned Native dataset allocation, if this handle uses a Native sink.
     * The exact same allocation must be reconstructed by the output handle codec.
     *
     * @return immutable dataset allocation, or empty for connector PageSink writes
     */
    default Optional<NativeWriteAllocation> nativeWriteAllocation() {
        return Optional.empty();
    }

    /**
     * Physical writer selector for the original output allocation. A connector using a Native
     * dataset allocation must declare its file format; legacy PageSink writes retain Parquet.
     */
    default String nativeWriteFileFormat() {
        var physical = nativePhysicalWriteAllocation();
        if (physical.isPresent()) {
            return physical.orElseThrow().policy().options().get("file.format");
        }
        if (nativeWriteAllocation().isPresent()) {
            throw new IllegalStateException("Native dataset write requires its connector's file format");
        }
        return "parquet";
    }

    /** Explicit Native physical schema contract; never inferred from ordinary column names. */
    default NativeDatasetSchemaProfile nativeDatasetSchemaProfile() {
        return NativeDatasetSchemaProfile.STANDARD;
    }

    /** Private original input allocation from the connector's frozen media schema, if explicitly issued. */
    default Optional<NativeOriginalArrowInputAllocation> nativeOriginalArrowInputAllocation() {
        return Optional.empty();
    }

    /** Only a typed original Blob CREATE exposes its actual empty definition under this contract. */
    default Optional<SourceTableState> originalBlobGenesisSource() { return Optional.empty(); }

    /** A positive P2 original-input APPEND; neither an ordinary output nor an empty declaration. */
    default Optional<SourceTableState> originalBlobAppendSource() { return Optional.empty(); }

    /** Opt-in to one bounded ordinary file, distinct from the private original-input producer. */
    default Optional<NativeDatasetFileLimits> nativeDatasetFileLimits() {
        return Optional.empty();
    }

    /** Exact ordered declared columns retained by the original ordinary Dataset handle. */
    default java.util.List<org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column>
            nativeDatasetFileColumns() {
        return java.util.List.of();
    }

    /** Exact accepted manifest version for an original ordinary APPEND, never a new storage authority. */
    default Optional<ExactObjectRevision> nativeDatasetFileBaseRevision() {
        return Optional.empty();
    }

    /** Exact format-owned source state captured by the original ordinary bounded file allocation. */
    default Optional<SourceTableState> nativeDatasetFileSource() {
        return Optional.empty();
    }

    /** Exact catalog-accepted base required by a positive Native Dataset write allocation. */
    default Optional<AcceptedSourceSnapshot> acceptedWriteBaseSnapshot() {
        return Optional.empty();
    }

    /** Frozen original typed Blob APPEND base marker; only the accepted owner qualifies its profile. */
    default boolean acceptedWriteBaseExtent() { return false; }

    /** Exact physical-file authority; mutually exclusive with a Native Dataset allocation. */
    default Optional<NativePhysicalWriteAllocation> nativePhysicalWriteAllocation() {
        return Optional.empty();
    }

    /**
     * Format identity captured when this write began.
     *
     * <p>Commit and recovery must compare this captured evidence with the live
     * table; an empty value means the write cannot be fenced against a
     * drop/recreate and must not be treated as matching.</p>
     */
    default Optional<org.pangrova.connector.api.metadata.table.TableIdentity> tableIdentity() {
        return Optional.empty();
    }
}

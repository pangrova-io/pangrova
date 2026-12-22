package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;

import java.util.List;

/**
 * SPI for managing snapshot pins that prevent compaction from deleting
 * snapshots still referenced by active indexes.
 *
 * <p>Snapshot tokens are opaque connector values. Implementations may interpret
 * their own tokens but must round-trip them without numeric coercion. Lifecycle
 * operations are idempotent for the exact {@link SnapshotPinOwner}.</p>
 */
@Experimental
public interface SnapshotPinProvider {

    /** Pins one immutable snapshot before any source inventory or row read. */
    void pinSnapshot(String catalogName,
                     String schemaName,
                     String tableName,
                     String snapshotToken,
                     SnapshotPinOwner owner);

    /** Releases exactly one owner's pin; a missing matching pin is a successful no-op. */
    void unpinSnapshot(String catalogName,
                       String schemaName,
                       String tableName,
                       String snapshotToken,
                       SnapshotPinOwner owner);

    /** Fails closed unless the exact owner's pin still resolves to the requested snapshot. */
    void validateSnapshotPin(String catalogName,
                             String schemaName,
                             String tableName,
                             String snapshotToken,
                             SnapshotPinOwner owner);

    /**
     * Reserves a scalar construction pin for the admitted physical source.
     * Providers may support ordinary acquisition without atomic owner qualification;
     * that never confers release authority.
     */
    default void pinScalarSnapshot(String catalog, String schema, String table, String snapshot,
            SnapshotPinOwner owner, PhysicalSourceOwner physicalOwner) {
        throw new UnsupportedOperationException("Connector does not support scalar construction pins");
    }

    /** Releases only an exact physical owner; lack of owner-atomic mutation must retain the hold. */
    default void unpinScalarSnapshot(String catalog, String schema, String table, String snapshot,
            SnapshotPinOwner owner, PhysicalSourceOwner physicalOwner) {
        throw new UnsupportedOperationException("Connector does not support incarnation-fenced scalar pin release");
    }

    /**
     * Reserves a non-index durable hold with a physical table incarnation fence.
     * Providers without an identity-bound metadata CAS must reject this contract.
     */
    default void pinRetainedSnapshot(String catalog, String schema, String table, String snapshot,
            SnapshotPinOwner owner, org.pangrova.connector.api.metadata.table.TableIdentity expected) {
        throw new UnsupportedOperationException("Connector does not support incarnation-fenced retained snapshots");
    }

    /**
     * Acquires the original training hold and proves the exact partition with its separate Native authority.
     * Ordinary pin/scan fallback does not satisfy a declared partition acquisition.
     */
    default void pinDeclaredPartition(String catalog, String schema, String table, SnapshotPinOwner owner,
            org.pangrova.connector.api.metadata.table.TableIdentity expected, SourceRetentionIdentity publication) {
        throw new UnsupportedOperationException("Connector does not support declared partition retention");
    }

    /** Same original hold, with an independently observed Worker pinned before physical verification. */
    default void pinDeclaredPartitionForWorker(String catalog, String schema, String table, SnapshotPinOwner owner,
            org.pangrova.connector.api.metadata.table.TableIdentity expected, SourceRetentionIdentity publication,
            org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker worker) {
        throw new UnsupportedOperationException("Connector does not support Worker-bound declared retention");
    }

    default void validateRetainedSnapshot(String catalog, String schema, String table, String snapshot,
            SnapshotPinOwner owner, org.pangrova.connector.api.metadata.table.TableIdentity expected) {
        throw new UnsupportedOperationException("Connector does not support incarnation-fenced retained snapshots");
    }

    /** Checks only a previously persisted declaration before the caller's independent Native verification. */
    default void validateDeclaredRetainedSnapshot(String catalog, String schema, String table, String snapshot,
            SnapshotPinOwner owner, org.pangrova.connector.api.metadata.table.TableIdentity expected) {
        throw new UnsupportedOperationException("Connector does not declare a catalog-only held snapshot check");
    }

    default void unpinRetainedSnapshot(String catalog, String schema, String table, String snapshot,
            SnapshotPinOwner owner, org.pangrova.connector.api.metadata.table.TableIdentity expected) {
        throw new UnsupportedOperationException("Connector does not support incarnation-fenced retained snapshots");
    }

    /**
     * Revokes a possibly unacknowledged acquisition and fences every future retry for this exact owner.
     * False means no such irreversible proof; a missing tag or elapsed lease is never a receipt.
     */
    default boolean revokeUnconfirmedRetainedSnapshot(String catalog, String schema, String table, String snapshot,
            SnapshotPinOwner owner, org.pangrova.connector.api.metadata.table.TableIdentity expected) {
        return false;
    }

    /** Returns every distinct opaque snapshot token currently pinned for the table. */
    List<String> getPinnedSnapshots(String catalogName,
                                    String schemaName,
                                    String tableName);

    /** Enumerates exact durable pins for one index, including retired generations. */
    List<SnapshotPinReference> getSnapshotPinsForIndex(String catalogName, String schemaName,
                                                       String tableName, String indexId);
}

package org.pangrova.connector.iceberg;

import org.apache.iceberg.SnapshotRef;
import org.pangrova.common.connector.SnapshotPinTags;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.MaterializationSourceFailureReason;
import org.pangrova.connector.api.exception.MaterializationSourceException;

/** Canonical owner-scoped tag identity shared by materialization acquisition and release. */
final class IcebergMaterializationPins {

    private IcebergMaterializationPins() {}

    static String tagName(String pinOwner, long snapshotId) {
        return SnapshotPinTags.MATERIALIZATION_PREFIX
                + Sha256Digests.sha256Hex(pinOwner).substring(0, 32) + '_' + snapshotId;
    }

    static void requirePermanent(SnapshotRef reference, long snapshotId, String tag) {
        requireExact(reference, snapshotId, tag);
        if (!Long.valueOf(Long.MAX_VALUE).equals(reference.maxRefAgeMs())) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                    "Materialization proof requires a non-expiring snapshot hold");
        }
    }

    static void requireExact(SnapshotRef reference, long snapshotId, String tag) {
        if (reference == null || !reference.isTag() || reference.snapshotId() != snapshotId) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                    "Iceberg materialization pin " + tag + " differs from snapshot " + snapshotId);
        }
    }
}

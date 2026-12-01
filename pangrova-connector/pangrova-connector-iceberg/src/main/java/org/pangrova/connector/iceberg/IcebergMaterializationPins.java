package org.pangrova.connector.iceberg;

import org.apache.iceberg.SnapshotRef;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.MaterializationSourceFailureReason;
import org.pangrova.connector.api.exception.MaterializationSourceException;

/** Canonical owner-scoped tag identity shared by materialization acquisition and release. */
final class IcebergMaterializationPins {
    private static final String TAG_PREFIX = "pangrova_materialization_";

    private IcebergMaterializationPins() {}

    static String tagName(String pinOwner, long snapshotId) {
        return TAG_PREFIX + Sha256Digests.sha256Hex(pinOwner).substring(0, 32) + '_' + snapshotId;
    }

    static void requireExact(SnapshotRef reference, long snapshotId, String tag) {
        if (reference == null || !reference.isTag() || reference.snapshotId() != snapshotId) {
            throw new MaterializationSourceException(MaterializationSourceFailureReason.PIN_UNSUPPORTED,
                    "Iceberg materialization pin " + tag + " differs from snapshot " + snapshotId);
        }
    }
}

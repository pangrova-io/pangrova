package org.pangrova.connector.iceberg.system;

import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.Table;

/** Owns the original selected SDK metadata without changing the snapshot selection or I/O owner. */
final class IcebergSystemSnapshotCopy {
    private IcebergSystemSnapshotCopy() {}

    static Snapshot copy(Table table, Snapshot selected) {
        if (selected == null) {
            return null;
        }
        // The SDK serializes inline v1 manifest paths via its dummy FileIO.
        // Initialize the original lazy SDK manifest descriptors with the real table FileIO first,
        // so serialization cannot replace their original I/O owner. The manifest-list form is unchanged.
        if (selected.manifestListLocation() == null) {
            selected.allManifests(table.io());
        }
        return SnapshotParser.fromJson(SnapshotParser.toJson(selected, false));
    }
}

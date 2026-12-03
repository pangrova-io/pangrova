package org.pangrova.connector.iceberg.manifest;

import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.types.Type.TypeID;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.exception.ConnectorException;

import java.util.Map;
import java.util.Objects;

/**
 * Qualification boundary for the physical manifest wire of the official Iceberg 1.12.0 SDK.
 * Its internal fixed-buffer Avro codec does not produce interoperable FIXED partition entries.
 * Ordinary FIXED data columns and transforms with non-FIXED partition results are independent.
 */
@Internal
public final class IcebergManifestCompatibility {
    private IcebergManifestCompatibility() {}

    /** Validate the physical partition result, not the source column or an unrelated historical spec. */
    public static void requireSpec(PartitionSpec spec) {
        Objects.requireNonNull(spec, "Iceberg manifest partition spec is unavailable");
        if (hasFixedPartition(spec)) {
            throw new ConnectorException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                    "Iceberg 1.12.0 does not qualify Avro FIXED partition manifest spec " + spec.specId());
        }
    }

    /** Exact per-manifest preflight when its retained spec map is already available. */
    public static void requireManifest(Map<Integer, PartitionSpec> specs, ManifestFile manifest) {
        requireSpec(specs.get(manifest.partitionSpecId()));
    }

    /**
     * Reject only selected manifest membership using the official manifest-list API. Normal tables
     * without a potentially affected spec do not incur another manifest-list read.
     */
    public static void requireSelected(Table table, Snapshot selected) {
        requireSelected(table.specs(), table.io(), selected);
    }

    private static void requireSelected(Map<Integer, PartitionSpec> specs, FileIO io, Snapshot selected) {
        if (selected == null || specs.values().stream().noneMatch(IcebergManifestCompatibility::hasFixedPartition)) {
            return;
        }
        for (ManifestFile manifest : selected.allManifests(io)) {
            requireManifest(specs, manifest);
        }
    }

    /** Purge and expiration may traverse every retained snapshot, rather than just the current head. */
    public static void requireAllRetained(Table table) {
        var specs = table.specs();
        if (specs.values().stream().noneMatch(IcebergManifestCompatibility::hasFixedPartition)) return;
        for (Snapshot snapshot : table.snapshots()) {
            for (ManifestFile manifest : snapshot.allManifests(table.io())) {
                requireManifest(specs, manifest);
            }
        }
    }

    /** Current SDK writes may create a new manifest and read both the original and current selected state. */
    public static void requireWrite(Table table, long baseSnapshotId) {
        requireSpec(table.spec());
        Snapshot current = table.currentSnapshot();
        requireSelected(table, current);
        if (baseSnapshotId >= 0 && (current == null || current.snapshotId() != baseSnapshotId)) {
            requireSelected(table, table.snapshot(baseSnapshotId));
        }
    }

    /** Check the exact SDK metadata base on every declaration-fenced write retry. */
    public static void requireWrite(TableMetadata metadata, FileIO io, long baseSnapshotId) {
        requireSpec(metadata.spec());
        Snapshot current = metadata.currentSnapshot();
        requireSelected(metadata.specsById(), io, current);
        if (baseSnapshotId >= 0 && (current == null || current.snapshotId() != baseSnapshotId)) {
            requireSelected(metadata.specsById(), io, metadata.snapshot(baseSnapshotId));
        }
    }

    private static boolean hasFixedPartition(PartitionSpec spec) {
        return spec.partitionType().fields().stream().anyMatch(field -> field.type().typeId() == TypeID.FIXED);
    }
}

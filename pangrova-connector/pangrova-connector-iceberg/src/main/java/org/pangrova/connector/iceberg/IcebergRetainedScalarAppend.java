package org.pangrova.connector.iceberg;

import org.apache.iceberg.DataOperations;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot.Member;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Pairwise evidence for the complete inventories already selected by the scalar refresh owner. */
final class IcebergRetainedScalarAppend {
    private IcebergRetainedScalarAppend() {}

    static boolean deleteFree(Table table, int files) {
        var snapshot = table.currentSnapshot();
        return snapshot != null && snapshot.summary() != null
                && Integer.toString(files).equals(snapshot.summary().get(SnapshotSummary.TOTAL_DATA_FILES_PROP))
                && snapshot.deleteManifests(table.io()).isEmpty();
    }

    static boolean appendedTo(Table table, long prior, int baseFiles, int totalFiles) {
        var snapshot = table.currentSnapshot();
        if (totalFiles <= baseFiles || !deleteFree(table, totalFiles)
                || !DataOperations.APPEND.equals(snapshot.operation())
                || !Objects.equals(snapshot.parentId(), prior)) return false;
        var parent = table.snapshot(prior);
        return parent != null && parent.schemaId() != null && parent.schemaId().equals(snapshot.schemaId())
                && snapshot.sequenceNumber() > parent.sequenceNumber()
                && Integer.toString(totalFiles - baseFiles).equals(
                        snapshot.summary().get(SnapshotSummary.ADDED_FILES_PROP));
    }

    // The Coordinator already proved base coverage and selected both exact SDK inventories. Match the
    // receipts without reopening the data files or listing the object store or data manifests again.
    static boolean unchanged(Map<String, Member> before, Map<String, Member> after,
            List<SnapshotDataFile> prior, List<SnapshotDataFile> target, List<SnapshotDataFile> retained) {
        if (prior.isEmpty() || prior.size() != retained.size() || prior.size() >= target.size()
                || prior.size() > before.size() || target.size() > after.size()) return false;
        var remaining = new HashMap<String, SnapshotDataFile>();
        for (var file : prior) {
            var member = before.get(file.path());
            if (member == null || member.revision().sizeBytes() != file.sizeBytes()
                    || !member.equals(after.get(file.path())) || !"parquet".equals(file.format())
                    || remaining.put(file.path(), file) != null) return false;
        }
        return completeAppend(after, target, retained, remaining);
    }

    private static boolean completeAppend(Map<String, Member> after, List<SnapshotDataFile> target,
            List<SnapshotDataFile> retained, Map<String, SnapshotDataFile> remaining) {
        var seen = new HashSet<String>();
        for (var file : retained) {
            if (!seen.add(file.path()) || !file.equals(remaining.get(file.path()))) return false;
        }
        seen.clear();
        for (var file : target) {
            var member = after.get(file.path());
            if (member == null || member.revision().sizeBytes() != file.sizeBytes()
                    || !"parquet".equals(file.format()) || !seen.add(file.path())) return false;
            var old = remaining.remove(file.path());
            if (old != null && !old.equals(file)) return false;
        }
        return remaining.isEmpty();
    }
}

package org.pangrova.connector.iceberg;

import org.apache.iceberg.DataOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot.Member;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/** Pairwise evidence for the complete inventories already selected by the scalar refresh owner. */
final class IcebergRetainedScalarAppend {
    private IcebergRetainedScalarAppend() {}

    static boolean deleteFree(Table table, int files) {
        return deleteFree(table, table.currentSnapshot(), files);
    }

    private static boolean deleteFree(Table table, Snapshot snapshot, int files) {
        return snapshot != null && snapshot.summary() != null
                && Integer.toString(files).equals(snapshot.summary().get(SnapshotSummary.TOTAL_DATA_FILES_PROP))
                && snapshot.deleteManifests(table.io()).isEmpty();
    }

    static boolean appendedTo(Table table, long prior, int baseFiles, int totalFiles) {
        var snapshot = table.currentSnapshot();
        if (baseFiles <= 0 || totalFiles <= baseFiles || !deleteFree(table, snapshot, totalFiles)) return false;
        int remaining = totalFiles;
        // Only follow links in the selected metadata. Each step must account for one or more
        // newly selected files, bounding work by the delta without opening historical manifests.
        while (remaining > baseFiles) {
            if (snapshot.snapshotId() == prior || snapshot.parentId() == null || snapshot.schemaId() == null
                    || !DataOperations.APPEND.equals(snapshot.operation())) return false;
            var summary = snapshot.summary();
            if (summary == null
                    || !Integer.toString(remaining).equals(summary.get(SnapshotSummary.TOTAL_DATA_FILES_PROP))
                    || !"0".equals(summary.getOrDefault(SnapshotSummary.DELETED_FILES_PROP, "0"))
                    || !"0".equals(summary.getOrDefault(SnapshotSummary.ADDED_DELETE_FILES_PROP, "0"))
                    || !"0".equals(summary.getOrDefault(SnapshotSummary.REMOVED_DELETE_FILES_PROP, "0"))) return false;
            int added = addedFiles(summary.get(SnapshotSummary.ADDED_FILES_PROP));
            if (added <= 0 || added > remaining - baseFiles) return false;
            var parent = table.snapshot(snapshot.parentId());
            if (parent == null || !snapshot.schemaId().equals(parent.schemaId())
                    || snapshot.sequenceNumber() <= parent.sequenceNumber()) return false;
            remaining -= added;
            snapshot = parent;
        }
        return snapshot.snapshotId() == prior;
    }

    private static int addedFiles(String value) {
        if (value == null) return 0;
        try {
            int count = Integer.parseInt(value);
            return Integer.toString(count).equals(value) ? count : 0;
        } catch (NumberFormatException invalid) {
            return 0;
        }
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

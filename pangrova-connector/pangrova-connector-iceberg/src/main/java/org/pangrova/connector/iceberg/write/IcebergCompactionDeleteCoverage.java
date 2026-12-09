package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Set;
import java.util.stream.Collectors;

/** The original SDK snapshot, not staging arrival order, owns delete-file removal coverage. */
final class IcebergCompactionDeleteCoverage {
    private IcebergCompactionDeleteCoverage() {}

    static Set<DeleteFile> covered(Table table, Snapshot snapshot, Set<DataFile> rewritten,
            Set<DeleteFile> candidates) {
        if (candidates.isEmpty()) return Set.of();
        var remaining = new LinkedHashMap<Identity, DeleteFile>();
        for (var file : candidates) remaining.putIfAbsent(Identity.of(file), file);
        var selected = rewritten.stream().map(DataFile::location).collect(Collectors.toSet());
        try (var tasks = table.newScan().useSnapshot(snapshot.snapshotId()).planFiles()) {
            for (var task : tasks) {
                if (!selected.contains(task.file().location())) {
                    for (var delete : task.deletes()) remaining.remove(Identity.of(delete));
                }
                if (remaining.isEmpty()) break;
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to verify original compaction delete-file coverage", failure);
        }
        return new HashSet<>(remaining.values());
    }

    /** A Puffin object can contain separate exact delete slices. */
    private record Identity(String location, FileContent content, int spec, Long sequence, Long fileSequence,
            Long offset, Long size) {
        static Identity of(DeleteFile file) {
            return new Identity(file.location(), file.content(), file.specId(), file.dataSequenceNumber(),
                    file.fileSequenceNumber(), file.contentOffset(), file.contentSizeInBytes());
        }
    }
}

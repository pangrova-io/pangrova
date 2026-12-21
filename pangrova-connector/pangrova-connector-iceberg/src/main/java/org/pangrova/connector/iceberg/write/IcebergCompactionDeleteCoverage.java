package org.pangrova.connector.iceberg.write;

import org.pangrova.connector.iceberg.manifest.IcebergManifestExecution;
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
        return covered(table, snapshot, rewritten, candidates, () -> {});
    }

    static Set<DeleteFile> covered(Table table, Snapshot snapshot, Set<DataFile> rewritten,
            Set<DeleteFile> candidates, Runnable checkpoint) {
        if (candidates.isEmpty()) return Set.of();
        var remaining = new LinkedHashMap<Identity, DeleteFile>();
        for (var file : candidates) remaining.putIfAbsent(Identity.of(file), file);
        var selected = rewritten.stream().map(DataFile::location).collect(Collectors.toSet());
        checkpoint.run();
        try (var tasks = IcebergManifestExecution.planFiles(
                table.newScan().useSnapshot(snapshot.snapshotId()))) {
            for (var task : tasks) {
                checkpoint.run();
                if (!selected.contains(task.file().location())) {
                    for (var delete : task.deletes()) remaining.remove(Identity.of(delete));
                }
                if (remaining.isEmpty()) break;
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to verify original compaction delete-file coverage", failure);
        }
        checkpoint.run();
        return new HashSet<>(remaining.values());
    }

    /** Rebinds the typed V3 original task sequences and selects only fully covered original deletes. */
    static IcebergCompactionMaintenance.ResolvedDeleteCoverage resolve(Table table,
            java.util.List<IcebergDeleteTaskProof> expected, java.util.Set<String> rewritten, Runnable checkpoint) {
        if (expected.isEmpty()) return new IcebergCompactionMaintenance.ResolvedDeleteCoverage(Set.of(), Set.of());
        var tasksByUri = new LinkedHashMap<String, IcebergDeleteTaskProof>();
        var eligible = new HashSet<IcebergDeleteTaskProof.FileIdentity>();
        var candidateUris = new HashSet<String>();
        for (var proof : expected) {
            if (!rewritten.contains(proof.data().uri()) || tasksByUri.putIfAbsent(proof.data().uri(), proof) != null) {
                throw new IllegalStateException("Iceberg original delete-aware data group is repeated or absent");
            }
            eligible.addAll(proof.deletes());
            proof.deletes().forEach(delete -> candidateUris.add(delete.uri()));
        }
        var actualData = new LinkedHashMap<String, DataFile>();
        var actualDeletes = new LinkedHashMap<IcebergDeleteTaskProof.FileIdentity, DeleteFile>();
        checkpoint.run();
        try (var scan = IcebergManifestExecution.planFiles(
                table.newScan().useSnapshot(table.currentSnapshot().snapshotId()))) {
            for (var task : scan) {
                checkpoint.run();
                var uri = task.file().location();
                var original = tasksByUri.get(uri);
                if (original != null) {
                    if (!original.equals(IcebergDeleteTaskProof.fromOriginal(task))
                            || actualData.putIfAbsent(uri, task.file().copy()) != null) {
                        throw new IllegalStateException("Iceberg V3 task differs from its original parent sequences");
                    }
                    for (var delete : task.deletes()) {
                        var identity = IcebergDeleteTaskProof.original(delete, table.specs().get(delete.specId()));
                        actualDeletes.putIfAbsent(identity, delete.copy());
                    }
                } else if (!rewritten.contains(uri)) {
                    for (var delete : task.deletes()) {
                        if (candidateUris.contains(delete.location())) {
                            eligible.remove(IcebergDeleteTaskProof.original(
                                    delete, table.specs().get(delete.specId())));
                        }
                    }
                }
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot rebind original Iceberg delete-aware parent tasks", failure);
        }
        checkpoint.run();
        if (actualData.size() != tasksByUri.size() || !actualDeletes.keySet().containsAll(eligible)) {
            throw new IllegalStateException("Iceberg V3 original parent coverage is incomplete");
        }
        return new IcebergCompactionMaintenance.ResolvedDeleteCoverage(Set.copyOf(actualData.values()),
                eligible.stream().map(actualDeletes::get).collect(Collectors.toUnmodifiableSet()));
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

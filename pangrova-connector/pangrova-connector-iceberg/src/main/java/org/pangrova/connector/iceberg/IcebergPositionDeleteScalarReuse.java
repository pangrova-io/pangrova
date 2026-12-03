package org.pangrova.connector.iceberg;

import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/** Exact v2 Parquet scalar-file values and ordinary position-delete scan qualification. */
final class IcebergPositionDeleteScalarReuse {
    private IcebergPositionDeleteScalarReuse() {}

    static boolean hasNoLiveDeletes(Catalog catalog, ConnectorReadSelection prior, ConnectorReadSelection target) {
        var table = selectedTable(catalog, prior, target).orElse(null);
        return table != null && hasNoLiveDeletes(table, prior, target);
    }

    static boolean provesOrdinary(Catalog catalog, ConnectorReadSelection prior, ConnectorReadSelection target,
            List<SnapshotDataFile> priorFiles, List<SnapshotDataFile> targetFiles,
            List<SnapshotDataFile> retainedFiles) {
        var table = selectedTable(catalog, prior, target).orElse(null);
        if (table == null) return false;
        // History may contain a commit not delivered to the durable event log.
        // Only actual selected SDK delete manifests can distinguish clean reads.
        return hasNoLiveDeletes(table, prior, target)
                || provesPositionDeletes(table, prior, target, priorFiles, targetFiles, retainedFiles);
    }

    static boolean proves(Catalog catalog, ConnectorReadSelection prior, ConnectorReadSelection target,
            List<SnapshotDataFile> priorFiles, List<SnapshotDataFile> targetFiles,
            List<SnapshotDataFile> retainedFiles) {
        var table = selectedTable(catalog, prior, target).orElse(null);
        return table != null && provesPositionDeletes(table, prior, target, priorFiles, targetFiles, retainedFiles);
    }

    private static Optional<Table> selectedTable(Catalog catalog,
            ConnectorReadSelection prior, ConnectorReadSelection target) {
        if (!(prior.handle() instanceof IcebergTableHandle oldHandle)
                || !(target.handle() instanceof IcebergTableHandle newHandle)
                || !prior.schemaIdentity().equals(target.schemaIdentity())) {
            return Optional.empty();
        }
        Table table = catalog.loadTable(TableIdentifier.of(newHandle.schemaName(), newHandle.tableName()));
        IcebergReadBinder.validate(table, oldHandle, prior);
        IcebergReadBinder.validate(table, newHandle, target);
        return Optional.of(table);
    }

    private static boolean hasNoLiveDeletes(Table table, ConnectorReadSelection prior, ConnectorReadSelection target) {
        return hasNoLiveDeletes(table, prior.snapshotId().orElseThrow())
                && hasNoLiveDeletes(table, target.snapshotId().orElseThrow());
    }

    private static boolean hasNoLiveDeletes(Table table, long snapshotId) {
        var snapshot = table.snapshot(snapshotId);
        if (snapshot == null) return false;
        for (var manifest : snapshot.deleteManifests(table.io())) {
            IcebergManifestCompatibility.requireManifest(table.specs(), manifest);
            try (var deletes = ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
                if (deletes.iterator().hasNext()) return false;
            } catch (IOException failure) {
                throw new UncheckedIOException("Unable to prove selected Iceberg delete inventory", failure);
            }
        }
        return true;
    }

    private static boolean provesPositionDeletes(Table table, ConnectorReadSelection prior,
            ConnectorReadSelection target, List<SnapshotDataFile> priorFiles,
            List<SnapshotDataFile> targetFiles, List<SnapshotDataFile> retainedFiles) {
        if (((IcebergTableHandle) prior.handle()).formatVersion() != 2
                || ((IcebergTableHandle) target.handle()).formatVersion() != 2) {
            return false;
        }
        var retained = byPath(retainedFiles);
        var old = observe(table, prior.snapshotId().orElseThrow(), byPath(priorFiles), retained);
        return old.isPresent() && old.equals(
                observe(table, target.snapshotId().orElseThrow(), byPath(targetFiles), retained));
    }

    private static Optional<Map<String, FileEvidence>> observe(
            Table table, long snapshotId, Map<String, SnapshotDataFile> expected,
            Map<String, SnapshotDataFile> retained) {
        var snapshot = table.snapshot(snapshotId);
        if (snapshot == null || !qualifiedDeleteManifests(table, snapshot)) {
            return Optional.empty();
        }
        IcebergManifestCompatibility.requireSelected(table, snapshot);
        var actual = new HashMap<String, FileEvidence>();
        var paths = new HashSet<String>();
        try (var tasks = table.newScan().useSnapshot(snapshotId).includeColumnStats().planFiles()) {
            for (FileScanTask task : tasks) {
                var file = task.file();
                if (!qualifiedData(task) || !paths.add(file.location())
                        || task.deletes().stream().anyMatch(delete -> !qualifiedPositionDelete(delete))) {
                    return Optional.empty();
                }
                var facts = new SnapshotDataFile(file.location(), file.recordCount(), file.fileSizeInBytes(),
                        "parquet");
                if (!facts.equals(expected.get(file.location()))) return Optional.empty();
                if (retained.containsKey(file.location())) {
                    if (!facts.equals(retained.get(file.location()))) return Optional.empty();
                    actual.put(file.location(), new FileEvidence(file.dataSequenceNumber(), file.fileSequenceNumber(),
                            Sha256Digests.sha256Hex(ContentFileParser.toJson(file, task.spec()))));
                }
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Unable to prove the complete selected Iceberg scan", failure);
        }
        return paths.equals(expected.keySet()) && actual.keySet().equals(retained.keySet())
                ? Optional.of(Map.copyOf(actual)) : Optional.empty();
    }

    private static Map<String, SnapshotDataFile> byPath(List<SnapshotDataFile> files) {
        return files.stream().collect(Collectors.toUnmodifiableMap(SnapshotDataFile::path, file -> file));
    }

    private static boolean qualifiedData(FileScanTask task) {
        var file = task.file();
        return file.content() == FileContent.DATA && qualifiedParquet(file)
                && file.dataSequenceNumber() != null && file.dataSequenceNumber() > 0
                && file.fileSequenceNumber() != null && file.fileSequenceNumber() > 0
                && task.start() == 0 && task.length() == file.fileSizeInBytes();
    }

    private static boolean qualifiedDeleteManifests(Table table, org.apache.iceberg.Snapshot snapshot) {
        for (var manifest : snapshot.deleteManifests(table.io())) {
            IcebergManifestCompatibility.requireManifest(table.specs(), manifest);
            try (var deletes = ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
                for (DeleteFile delete : deletes) {
                    if (!qualifiedPositionDelete(delete)) return false;
                }
            } catch (IOException failure) {
                throw new UncheckedIOException("Unable to prove selected Iceberg delete manifests", failure);
            }
        }
        return true;
    }

    private static boolean qualifiedPositionDelete(DeleteFile delete) {
        return delete.content() == FileContent.POSITION_DELETES && qualifiedParquet(delete)
                && delete.contentOffset() == null && delete.contentSizeInBytes() == null
                && delete.dataSequenceNumber() != null && delete.dataSequenceNumber() > 0
                && delete.fileSequenceNumber() != null && delete.fileSequenceNumber() > 0;
    }

    private static boolean qualifiedParquet(ContentFile<?> file) {
        return file.format() == FileFormat.PARQUET && file.fileSizeInBytes() > 0 && file.recordCount() >= 0
                && (file.keyMetadata() == null || !file.keyMetadata().hasRemaining());
    }

    private record FileEvidence(long dataSequence, long fileSequence, String metadataSha256) {}
}

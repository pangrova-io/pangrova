package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.connector.paimon.index.PaimonSnapshotAwareMetadata;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/** Pairwise Paimon append-only scalar reuse proof over actual retained SDK file metadata. */
final class PaimonAppendScalarReuse {
    private PaimonAppendScalarReuse() {}

    static boolean proves(Catalog catalog, ConnectorReadSelection prior, ConnectorReadSelection target,
            List<SnapshotDataFile> retainedFiles) {
        if (!prior.schemaIdentity().equals(target.schemaIdentity()) || prior.schemaIdentity().isEmpty()) {
            return false;
        }
        var expected = retainedFiles.stream().collect(
                Collectors.toUnmodifiableMap(SnapshotDataFile::path, file -> file));
        var old = rawAppendFiles(catalog, prior, expected, true);
        if (old.isEmpty()) return false;
        var current = rawAppendFiles(catalog, target, expected, false);
        // The official SDK DataFileMeta equality includes schema ID, sequence
        // numbers, row count, size, stats, extra files and physical path fields.
        return old.equals(current);
    }

    private static Optional<RawAppendProof> rawAppendFiles(
            Catalog catalog, ConnectorReadSelection source, Map<String, SnapshotDataFile> expected,
            boolean requireEntirePriorInventory) {
        if (!(source.handle() instanceof PaimonTableHandle handle)
                || source.state() != ReadSnapshotState.SNAPSHOT || handle.incrementalRange().isPresent()) {
            return Optional.empty();
        }
        var table = PaimonReadBinder.requireSelectedTable(PaimonReadBinder.load(catalog, handle), handle);
        if (!(table instanceof AppendOnlyFileStoreTable) || !table.primaryKeys().isEmpty()) {
            return Optional.empty();
        }
        var snapshot = PaimonReadBinder.validateSelected(table, handle, source.sourceIdentity());
        if (snapshot == null || snapshot.id() != source.snapshotId().orElseThrow()) {
            return Optional.empty();
        }
        var view = PaimonSnapshotScanView.open(table, handle, snapshot);
        // Equality of selected declarations alone does not prove that SDK file
        // values use the same schema. Require the actual immutable schema ID
        // selected for each retained snapshot (not the latest table schema).
        if (view.schema().id() != snapshot.schemaId()
                || new org.apache.paimon.CoreOptions(view.options()).deletionVectorsEnabled()) {
            return Optional.empty();
        }
        var actual = new HashMap<String, DataFileMeta>();
        for (var split : view.newReadBuilder().newScan().plan().splits()) {
            if (!(split instanceof DataSplit data) || data.snapshotId() != snapshot.id()
                    || !PaimonSnapshotAwareMetadata.hasIndependentlyReadableFiles(data)
                    || !collectRetained(data, expected, actual, requireEntirePriorInventory)) {
                return Optional.empty();
            }
        }
        if (!actual.keySet().equals(expected.keySet())) {
            return Optional.empty();
        }
        // Compare the actual SDK read-view options. Current declarations may
        // inject PATH while historical schema declarations omit it; open()
        // already canonicalizes both to the verified physical table location.
        // Only the intentionally different selected snapshot is excluded.
        var options = new HashMap<>(view.options());
        options.remove(org.apache.paimon.CoreOptions.SCAN_SNAPSHOT_ID.key());
        return Optional.of(new RawAppendProof(view.schema().id(), Map.copyOf(options), Map.copyOf(actual)));
    }

    private record RawAppendProof(long schemaId, Map<String, String> readOptions, Map<String, DataFileMeta> files) {}

    private static boolean collectRetained(DataSplit split, Map<String, SnapshotDataFile> expected,
            Map<String, DataFileMeta> actual, boolean requireEntirePriorInventory) {
        for (var file : split.dataFiles()) {
            String path = PaimonSnapshotAwareMetadata.dataFilePath(split, file);
            var requested = expected.get(path);
            if (requested == null) {
                if (requireEntirePriorInventory) return false;
            } else if (!requested.equals(PaimonSnapshotAwareMetadata.describeFile(split, file))
                    || actual.putIfAbsent(path, file) != null) {
                return false;
            }
        }
        return true;
    }
}

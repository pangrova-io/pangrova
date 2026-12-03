package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.indexing.build.DataFileInfo;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Snapshot-pinned file delta used to build one immutable index generation. */
record IndexRefreshInput(
        String sourceSnapshot,
        List<DataFileInfo> addedFiles,
        List<String> removedFiles,
        boolean forceReplacement,
        boolean isolateUntrustedNativeBase,
        Optional<ConnectorReadSelection> emptySource) {

    IndexRefreshInput(String sourceSnapshot, List<DataFileInfo> addedFiles,
                      List<String> removedFiles, boolean forceReplacement) {
        this(sourceSnapshot, addedFiles, removedFiles, forceReplacement, false);
    }

    IndexRefreshInput(String sourceSnapshot, List<DataFileInfo> addedFiles,
                      List<String> removedFiles, boolean forceReplacement, boolean isolateUntrustedNativeBase) {
        this(sourceSnapshot, addedFiles, removedFiles, forceReplacement, isolateUntrustedNativeBase, Optional.empty());
    }

    /** Empty replacement is admitted only with the exact typed selected source. */
    static IndexRefreshInput emptyReplacement(ConnectorReadSelection source) {
        return new IndexRefreshInput("", List.of(), List.of(), true, false, Optional.of(source));
    }

    IndexRefreshInput {
        if (isolateUntrustedNativeBase && (!forceReplacement || emptySource.isPresent())) {
            throw new IllegalArgumentException("Untrusted Native coverage requires full replacement");
        }
        validateSource(sourceSnapshot, addedFiles, removedFiles, forceReplacement, emptySource);
        addedFiles = List.copyOf(addedFiles);
        removedFiles = List.copyOf(removedFiles);
        Set<String> addedPaths = new HashSet<>();
        for (DataFileInfo file : addedFiles) {
            if (!addedPaths.add(file.filePath())) {
                throw new IllegalArgumentException(
                        "Duplicate added file: " + file.filePath());
            }
        }
        Set<String> removedPaths = new HashSet<>();
        for (String path : removedFiles) {
            if (path == null || path.isBlank() || !removedPaths.add(path)) {
                throw new IllegalArgumentException(
                        "Removed files must be non-blank and unique");
            }
        }
    }

    private static void validateSource(String snapshot, List<DataFileInfo> added, List<String> removed,
            boolean forceReplacement, Optional<ConnectorReadSelection> emptySource) {
        if (emptySource.isEmpty()) {
            if (snapshot == null || snapshot.isBlank()) {
                throw new IllegalArgumentException("sourceSnapshot must not be blank");
            }
            return;
        }
        var selected = emptySource.orElseThrow();
        if (!"".equals(snapshot) || !forceReplacement || !added.isEmpty() || !removed.isEmpty()
                || selected.state() != ReadSnapshotState.EMPTY || selected.schemaIdentity().isEmpty()
                || selected.handle().incrementalRange().isPresent()) {
            throw new IllegalArgumentException("Empty refresh requires an exact selected empty source");
        }
    }
}

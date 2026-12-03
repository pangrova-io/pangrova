package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.index.SnapshotFileDelta;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Complete target inventory and exact published-base paths observed under the index owner. */
final class IndexSnapshotCoverage {
    private final List<SnapshotDataFile> files;
    private final Map<String, SnapshotDataFile> byPath;
    private final Set<String> indexed;

    IndexSnapshotCoverage(List<SnapshotDataFile> files, Set<String> indexed) {
        this.files = List.copyOf(files);
        var observed = new HashMap<String, SnapshotDataFile>();
        for (var file : files) {
            if (observed.putIfAbsent(file.path(), file) != null) {
                throw new IllegalArgumentException("Duplicate file in target snapshot: " + file.path());
            }
        }
        this.byPath = Map.copyOf(observed);
        this.indexed = Set.copyOf(indexed);
    }

    int total() { return files.size(); }

    int covered() { return Math.toIntExact(indexed.stream().filter(byPath::containsKey).count()); }

    boolean exact() { return indexed.equals(byPath.keySet()); }

    double ratio() {
        return files.isEmpty() ? (indexed.isEmpty() ? 1.0 : 0.0) : (double) covered() / files.size();
    }

    SnapshotFileDelta replacement() { return new SnapshotFileDelta(files, List.copyOf(indexed)); }

    /** A reported delta may reuse an artifact only if it exactly transforms base into target. */
    boolean proves(SnapshotFileDelta delta) {
        var predicted = new HashSet<>(indexed);
        for (var path : delta.removed()) {
            if (!predicted.remove(path)) return false;
        }
        for (var file : delta.added()) {
            if (!file.equals(byPath.get(file.path())) || !predicted.add(file.path())) return false;
        }
        return predicted.equals(byPath.keySet());
    }
}

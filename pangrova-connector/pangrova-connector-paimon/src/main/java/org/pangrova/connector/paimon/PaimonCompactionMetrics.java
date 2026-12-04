package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.table.FileStoreTable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Data-file effects of a single committed SDK compaction delta. A same-path
 * level promotion is metadata-only and does not count as a physical rewrite.
 * No full table listing or payload reads are needed for this observation.
 */
record PaimonCompactionMetrics(long filesCompacted, long filesProduced, long bytesRewritten, long bytesSaved) {
    private static final Logger LOG = LoggerFactory.getLogger(PaimonCompactionMetrics.class);

    // This is a reporting bound, not a compaction size restriction. Beyond it
    // the result explicitly omits these metrics; distributed receipts will
    // aggregate per-task bounded observations without a full in-memory delta.
    private static final long MAX_ENTRIES = 65_536;
    static final PaimonCompactionMetrics NONE = new PaimonCompactionMetrics(0, 0, 0, 0);

    static Optional<PaimonCompactionMetrics> observe(FileStoreTable table, Snapshot snapshot) {
        try {
            return calculate(table, snapshot);
        } catch (RuntimeException failure) {
            LOG.warn("event=paimon_compaction_metrics_unavailable snapshot={}", snapshot.id(), failure);
            return Optional.empty();
        }
    }

    private static Optional<PaimonCompactionMetrics> calculate(FileStoreTable table, Snapshot snapshot) {
        var store = table.store();
        var manifests = store.manifestListFactory().create().readDeltaManifests(snapshot);
        var reader = table.newSnapshotReader();
        Map<String, Long> removed = new HashMap<>();
        Map<String, Long> added = new HashMap<>();
        long entries = 0;
        for (var manifest : manifests) {
            entries = Math.addExact(entries, Math.addExact(manifest.numAddedFiles(), manifest.numDeletedFiles()));
            if (entries > MAX_ENTRIES) {
                return Optional.empty();
            }
            for (var entry : reader.readManifest(manifest)) {
                var path = store.pathFactory().createDataFilePathFactory(entry.partition(), entry.bucket())
                        .toPath(entry.file()).toString();
                long size = entry.file().fileSize();
                var files = entry.kind() == FileKind.DELETE ? removed : added;
                if (size < 0 || files.putIfAbsent(path, size) != null
                        || (long) removed.size() + added.size() > MAX_ENTRIES) {
                    return Optional.empty();
                }
            }
        }
        // Same-path promotion has no data-file bytes rewritten; any difference
        // in size cannot be classified as such from this metadata and is unknown.
        for (var entry : removed.entrySet()) {
            Long replacement = added.get(entry.getKey());
            if (replacement != null && !replacement.equals(entry.getValue())) {
                return Optional.empty();
            }
        }
        for (String path : added.keySet().stream().filter(removed::containsKey).toList()) {
            removed.remove(path);
            added.remove(path);
        }
        long inputBytes = totalBytes(removed);
        long outputBytes = totalBytes(added);
        return Optional.of(new PaimonCompactionMetrics(removed.size(), added.size(), inputBytes,
                Math.subtractExact(inputBytes, outputBytes)));
    }

    private static long totalBytes(Map<String, Long> files) {
        return files.values().stream().mapToLong(Long::longValue).reduce(0L, Math::addExact);
    }
}

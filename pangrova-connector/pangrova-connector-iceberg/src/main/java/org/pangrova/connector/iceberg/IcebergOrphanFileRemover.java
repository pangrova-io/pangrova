package org.pangrova.connector.iceberg;

import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.cache.CacheEvictionListener;
import org.pangrova.connector.iceberg.manifest.IcebergManifestCompatibility;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ReachableFileUtil;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Sweeps an Iceberg table location for orphan files — files that are not
 * reachable from any snapshot or table metadata and are older than a cutoff —
 * and deletes them via a prefix-capable {@link FileIO}.
 */
final class IcebergOrphanFileRemover {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergOrphanFileRemover.class);

    private static final int HINT_BATCH_SIZE = 128;

    private IcebergOrphanFileRemover() {}

    /** Aggregated outcome of an orphan-file sweep. */
    record SweepResult(long scannedCount, long orphanCount, long deletedCount, long deletedBytes) {}

    /**
     * Scans the table location and deletes unreachable files older than the cutoff.
     *
     * @param table        the table whose location is swept
     * @param prefixIO     prefix-capable FileIO used for listing and deletion
     * @param olderThanMs  files created at/after this timestamp are kept
     * @param tableName    table name used for failure logging
     * @return the sweep outcome
     */
    static SweepResult sweep(Table table, SupportsPrefixOperations prefixIO,
                             long olderThanMs, String tableName) {
        return sweep(table, prefixIO, olderThanMs, tableName, false);
    }

    /**
     * Scans the table location and, unless {@code dryRun}, deletes unreachable files older than
     * the cutoff. A dry run reports the exact candidates without deleting anything.
     */
    static SweepResult sweep(Table table, SupportsPrefixOperations prefixIO,
                             long olderThanMs, String tableName, boolean dryRun) {
        return sweep(table, prefixIO, olderThanMs, tableName, dryRun, CacheEvictionListener.NOOP);
    }

    static SweepResult sweep(Table table, SupportsPrefixOperations prefixIO, long olderThanMs, String tableName,
            boolean dryRun, CacheEvictionListener listener) {
        return sweep(table, prefixIO, olderThanMs, tableName, dryRun, listener, () -> {});
    }

    static SweepResult sweep(Table table, SupportsPrefixOperations prefixIO, long olderThanMs, String tableName,
            boolean dryRun, CacheEvictionListener listener, Runnable requireAuthority) {
        requireAuthority.run();
        try (var reachable = new IcebergReachablePaths(table.location())) {
            collectReachableFiles(table, reachable);
            reachable.seal();
            return sweepMarked(table, prefixIO, olderThanMs, tableName, dryRun, listener, reachable,
                    requireAuthority);
        } catch (IOException failure) {
            throw new UncheckedIOException("Iceberg reachability operation incomplete for " + tableName, failure);
        }
    }

    private static SweepResult sweepMarked(Table table, SupportsPrefixOperations prefixIO, long olderThanMs,
            String tableName, boolean dryRun, CacheEvictionListener listener, IcebergReachablePaths reachable,
            Runnable requireAuthority) throws IOException {
        long orphanCount = 0;
        long deletedCount = 0;
        long deletedBytes = 0;
        long scannedCount = 0;
        // A failed mutation has an uncertain provider outcome: never count it or replay it here.
        // Keep completed cache hints even if a later delete or listing page fails.
        try (var hints = new RemovedFileHints(listener)) {
            String root = table.location();
            String directory = root.endsWith("/") ? root : root + "/";
            for (FileInfo fileInfo : prefixIO.listPrefix(directory)) {
                scannedCount++;
                if (fileInfo.createdAtMillis() >= olderThanMs) {
                    continue;
                }
                String location = fileInfo.location();
                if (reachable.contains(canonicalize(location))) {
                    continue;
                }
                requireChild(root, location, dryRun);
                orphanCount++;
                if (dryRun) {
                    continue;
                }
                requireAuthority.run();
                try {
                    prefixIO.deleteFile(location);
                } catch (RuntimeException failure) {
                    throw new IllegalStateException("Iceberg orphan removal incomplete for " + tableName
                            + " after " + deletedCount + " acknowledged deletes and " + scannedCount
                            + " scanned entries; last delete outcome is unconfirmed", failure);
                }
                deletedCount++;
                deletedBytes += fileInfo.size();
                hints.add(location);
            }
        }
        return new SweepResult(scannedCount, orphanCount, deletedCount, deletedBytes);
    }

    /** A catalog-wide FileIO or an object prefix listing is not a table deletion grant. */
    private static void requireChild(String root, String location, boolean dryRun) throws IOException {
        if (StorageObjectScope.remoteProvider(root).isPresent()) {
            StorageObjectScope.object(java.net.URI.create(root).getScheme(), root, location);
            return;
        }
        var base = new org.apache.hadoop.fs.Path(root).toUri();
        var file = new org.apache.hadoop.fs.Path(location).toUri();
        String scheme = base.getScheme() == null ? "file" : base.getScheme();
        String fileScheme = file.getScheme() == null ? "file" : file.getScheme();
        String prefix = base.getPath().replaceAll("/+$", "") + "/";
        if (!scheme.equals(fileScheme) || !java.util.Objects.equals(base.getAuthority(), file.getAuthority())
                || !file.getPath().startsWith(prefix) || file.getPath().length() == prefix.length()
                || !prefix.startsWith("/") || prefix.equals("/")) {
            throw new IllegalArgumentException("Iceberg orphan candidate is outside the original table directory");
        }
        if (!dryRun && scheme.equals("file") && base.getAuthority() == null) {
            var selected = java.nio.file.Path.of(file.getPath());
            var expected = java.nio.file.Path.of(base.getPath()).toRealPath()
                    .resolve(file.getPath().substring(prefix.length()));
            if (!selected.toRealPath().equals(expected)
                    || !java.nio.file.Files.isRegularFile(selected, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                throw new IllegalArgumentException("Iceberg orphan candidate is not a direct table file");
            }
        }
    }

    /** Cache hints are best effort, not physical delete receipts. */
    private static final class RemovedFileHints implements AutoCloseable {
        private final CacheEvictionListener listener;
        private final List<String> pending = new ArrayList<>(HINT_BATCH_SIZE);

        private RemovedFileHints(CacheEvictionListener listener) {
            this.listener = listener;
        }

        private void add(String location) {
            pending.add(location);
            if (pending.size() == HINT_BATCH_SIZE) {
                flush();
            }
        }

        private void flush() {
            if (!pending.isEmpty()) {
                try {
                    listener.onFilesRemoved(List.copyOf(pending), "remove_orphan_files");
                } catch (RuntimeException unavailable) {
                    LOG.warn("event=iceberg_orphan_cache_hints_failed count={}", pending.size(), unavailable);
                } finally {
                    pending.clear();
                }
            }
        }

        @Override
        public void close() {
            flush();
        }
    }

    /**
     * Collects all files that are still reachable from any snapshot or table metadata.
     * Anything outside this set under the table location and older than the cutoff
     * is considered orphaned.
     */
    private static void collectReachableFiles(Table table, IcebergReachablePaths reachable) throws IOException {

        // Store one canonical form per path: the previous code kept both the raw
        // and the scheme-stripped form for every reachable file, doubling peak
        // memory on tables with millions of data files.
        addAllCanonical(reachable, ReachableFileUtil.metadataFileLocations(table, true));
        String versionHint = ReachableFileUtil.versionHintLocation(table);
        if (versionHint != null) {
            reachable.add(canonicalize(versionHint));
        }

        // Manifest list files for all snapshots
        addAllCanonical(reachable, ReachableFileUtil.manifestListLocations(table));

        // Statistics files (Puffin, etc.)
        addAllCanonical(reachable, ReachableFileUtil.statisticsFilesLocations(table));

        // Manifest files + every data/delete file path referenced by them.
        // ManifestFiles.readPaths works for both DATA and DELETES manifests.
        FileIO io = table.io();
        for (Snapshot snapshot : table.snapshots()) {
            for (ManifestFile manifest : snapshot.allManifests(io)) {
                reachable.add(canonicalize(manifest.path()));
                addManifestEntryPaths(table, manifest, reachable);
            }
        }
    }

    private static void addAllCanonical(IcebergReachablePaths target, Iterable<String> paths) throws IOException {
        for (String path : paths) {
            target.add(canonicalize(path));
        }
    }

    private static void addManifestEntryPaths(
            Table table, ManifestFile manifest, IcebergReachablePaths reachable) throws IOException {
        IcebergManifestCompatibility.requireManifest(table.specs(), manifest);
        try (org.apache.iceberg.io.CloseableIterable<String> paths =
                org.apache.iceberg.ManifestFiles.readPaths(
                        manifest, table.io(), table.specs())) {
            for (String path : paths) {
                reachable.add(canonicalize(path));
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Incomplete Iceberg manifest reachability: " + manifest.path(), failure);
        }
    }

    /**
     * Strips a URI scheme prefix (e.g. {@code file:}, {@code s3:}, {@code hdfs:}) so
     * paths reported by {@code listPrefix} (which may omit the scheme) compare equal
     * to paths recorded in manifests (which usually include it).
     */
    private static String canonicalize(String path) {
        if (path == null) {
            return null;
        }
        if (path.startsWith("file:///")) {
            return path.substring("file://".length());
        }
        int schemeIdx = path.indexOf("://");
        if (schemeIdx > 0) {
            return path.substring(schemeIdx + 2); // keep //...
        }
        if (path.startsWith("file:")) {
            return path.substring("file:".length());
        }
        return path;
    }
}

package org.pangrova.connector.iceberg;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Orphan removal had no tests. These pin the safety-critical behaviour: a file is
 * deleted only when it is both unreachable and older than the cutoff, and the
 * canonical-form matching used by {@code collectReachableFiles} keeps reachable
 * metadata alive.
 */
class IcebergOrphanFileRemoverTest {

    @TempDir
    Path warehouse;

    /** HadoopFileIO exposes prefix operations without declaring the interface. */
    private static class PrefixFileIO implements SupportsPrefixOperations {
        private final HadoopFileIO delegate;

        PrefixFileIO(HadoopFileIO delegate) {
            this.delegate = delegate;
        }

        @Override public Iterable<FileInfo> listPrefix(String prefix) {
            return delegate.listPrefix(prefix);
        }

        @Override public void deletePrefix(String prefix) {
            delegate.deletePrefix(prefix);
        }

        @Override public InputFile newInputFile(String path) {
            return delegate.newInputFile(path);
        }

        @Override public OutputFile newOutputFile(String path) {
            return delegate.newOutputFile(path);
        }

        @Override public void deleteFile(String path) {
            delegate.deleteFile(path);
        }

        @Override public Map<String, String> properties() {
            return Map.of();
        }
    }

    private static Path localPath(String location) {
        return location.contains("://") ? Path.of(URI.create(location)) : Path.of(location);
    }

    private Table createTable(HadoopCatalog catalog, String name) {
        return catalog.createTable(
                TableIdentifier.of("db", name),
                new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
    }

    @Test
    void deletesOnlyUnreachableFilesOlderThanTheCutoff() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var catalog = new HadoopCatalog(new Configuration(), warehouse.toString());
        Table table = createTable(catalog, "orphan_files");

        Path tableRoot = localPath(table.location());
        Path dataDir = tableRoot.resolve("data");
        Files.createDirectories(dataDir);
        Path orphan = dataDir.resolve("orphan" + FileFormat.PARQUET.toString().toLowerCase());
        Path recent = dataDir.resolve("recent" + FileFormat.PARQUET.toString().toLowerCase());
        Files.write(orphan, new byte[] {1, 2, 3});
        Files.write(recent, new byte[] {4});

        long cutoff = System.currentTimeMillis();
        Files.setLastModifiedTime(orphan, FileTime.fromMillis(cutoff - 60_000));
        Files.setLastModifiedTime(recent, FileTime.fromMillis(cutoff + 60_000));

        try (var hadoopIO = new HadoopFileIO(new Configuration())) {
            var io = new PrefixFileIO(hadoopIO);
            var result = IcebergOrphanFileRemover.sweep(table, io, cutoff, "db.orphan_files", false);
            assertThat(result.deletedCount()).isEqualTo(1);
            assertThat(result.scannedCount()).isGreaterThanOrEqualTo(2);
        }

        assertThat(Files.exists(orphan)).as("unreachable + old must be deleted").isFalse();
        assertThat(Files.exists(recent)).as("newer than cutoff must be kept").isTrue();
        // Metadata JSON is reachable and must survive even though it is old enough.
        assertThat(Files.exists(tableRoot.resolve("metadata"))).isTrue();
        try (var stream = Files.list(tableRoot.resolve("metadata"))) {
            assertThat(stream.count()).isPositive();
        }
    }

    @Test
    void prefixListingCannotAuthorizeAnotherTableOrUnmarkAnAliasedMetadataPath() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString());
                var hadoopIO = new HadoopFileIO(new Configuration())) {
            var table = createTable(catalog, "protected_table");
            var directory = localPath(table.location());
            var foreign = Files.createDirectories(directory.resolveSibling("protected_table_history"));
            var data = Files.writeString(foreign.resolve("retained.parquet"), "retained");
            var metadata = directory.resolve("metadata/version-hint.text");
            var io = new PrefixFileIO(hadoopIO) {
                @Override public Iterable<FileInfo> listPrefix(String prefix) {
                    assertThat(prefix).endsWith("/");
                    return List.of(new FileInfo(metadata.toUri().toString(), 1, 0),
                            new FileInfo(data.toString(), 8, 0));
                }

                @Override public void deleteFile(String path) {
                    throw new AssertionError("Neither reachable metadata nor a sibling table can be deleted");
                }
            };
            assertThatThrownBy(() -> IcebergOrphanFileRemover.sweep(table, io, 1, table.name()))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("outside the original table");
            assertThat(metadata).exists();
            assertThat(data).exists();
        }
    }

    @Test
    void retiredLeaseStopsTheNextDeleteInTheSameListing() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString());
                var hadoopIO = new HadoopFileIO(new Configuration())) {
            var table = createTable(catalog, "retired_lease");
            var root = Files.createDirectories(localPath(table.location()).resolve("data"));
            var first = Files.writeString(root.resolve("first.parquet"), "old");
            var second = Files.writeString(root.resolve("second.parquet"), "old");
            var io = new PrefixFileIO(hadoopIO) {
                @Override public Iterable<FileInfo> listPrefix(String prefix) {
                    return List.of(new FileInfo(first.toString(), 3, 0), new FileInfo(second.toString(), 3, 0));
                }
            };
            assertThatThrownBy(() -> IcebergOrphanFileRemover.sweep(table, io, 1, table.name(), false,
                    org.pangrova.connector.api.cache.CacheEvictionListener.NOOP, () -> {
                        if (!Files.exists(first)) throw new IllegalStateException("lease retired");
                    })).hasMessageContaining("lease retired");
            assertThat(first).doesNotExist();
            assertThat(second).exists();
        }
    }

    @Test
    void midSweepFailurePreservesAcknowledgedHintPagesAndStopsFurtherDeletes() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString());
                var hadoopIO = new HadoopFileIO(new Configuration())) {
            Table table = createTable(catalog, "partial_orphan_files");
            Path dataDir = Files.createDirectories(localPath(table.location()).resolve("data"));
            List<String> candidates = new ArrayList<>();
            for (int i = 0; i < 133; i++) {
                candidates.add(Files.writeString(dataDir.resolve(i + ".parquet"), "fixture").toString());
            }
            var io = new PrefixFileIO(hadoopIO) {
                @Override public Iterable<FileInfo> listPrefix(String prefix) {
                    return candidates.stream().map(path -> new FileInfo(path, 7, 0)).toList();
                }

                @Override public void deleteFile(String path) {
                    if (candidates.get(131).equals(path)) {
                        throw new IllegalStateException("provider did not acknowledge");
                    }
                    super.deleteFile(path);
                }
            };

            List<List<String>> hints = new ArrayList<>();
            assertThatThrownBy(() -> IcebergOrphanFileRemover.sweep(table, io, 1, table.name(), false,
                    (paths, reason) -> hints.add(List.copyOf(paths))))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("131 acknowledged deletes and 132 scanned entries")
                    .hasRootCauseMessage("provider did not acknowledge");
            assertThat(hints).hasSize(2);
            assertThat(hints.get(0)).hasSize(128);
            assertThat(hints.get(1)).containsExactlyElementsOf(candidates.subList(128, 131));
            assertThat(hints.stream().flatMap(List::stream).toList())
                    .containsExactlyElementsOf(candidates.subList(0, 131));
            assertThat(candidates.subList(0, 131)).allMatch(path -> !Files.exists(Path.of(path)));
            assertThat(candidates.subList(131, 133)).allMatch(path -> Files.exists(Path.of(path)));
        }
    }

    @Test
    void dryRunMatchesALargeOfficialManifestAgainstAnUnsortedListing() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString());
                var hadoopIO = new HadoopFileIO(new Configuration())) {
            Table table = catalog.createTable(TableIdentifier.of("db", "large_manifest"),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
                    org.apache.iceberg.PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            String prefix = table.location() + "/data/synthetic/long-manifest-file-name-";
            var builder = org.apache.iceberg.DataFiles.builder(table.spec()).withFormat(FileFormat.PARQUET)
                    .withRecordCount(1).withFileSizeInBytes(8);
            var writer = org.apache.iceberg.ManifestFiles.write(2, table.spec(),
                    table.io().newOutputFile(table.location() + "/metadata/fixture.avro"), null);
            try (writer) {
                for (int i = 0; i < 40_000; i++) {
                    writer.add(builder.withPath(prefix + i + ".parquet").build());
                }
            }
            table.newFastAppend().appendManifest(writer.toManifestFile()).commit();
            var io = new PrefixFileIO(hadoopIO) {
                @Override public Iterable<FileInfo> listPrefix(String path) {
                    return List.of(new FileInfo(prefix + "39999.parquet", 8, 1),
                            new FileInfo(prefix + "missing.parquet", 8, 1),
                            new FileInfo(prefix + "0.parquet", 8, 1));
                }
                @Override public void deleteFile(String location) {
                    throw new AssertionError("Dry run must not mutate");
                }
            };
            assertThat(IcebergOrphanFileRemover.sweep(table, io, 10, table.name(), true))
                    .isEqualTo(new IcebergOrphanFileRemover.SweepResult(3, 1, 0, 0));
        }
    }

    @Test
    void dryRunReportsWithoutDeleting() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var catalog = new HadoopCatalog(new Configuration(), warehouse.toString());
        Table table = createTable(catalog, "orphan_dry_run");

        Path dataDir = localPath(table.location()).resolve("data");
        Files.createDirectories(dataDir);
        Path orphan = dataDir.resolve("orphan.parquet");
        Files.write(orphan, new byte[] {9});
        long cutoff = System.currentTimeMillis();
        Files.setLastModifiedTime(orphan, FileTime.fromMillis(cutoff - 60_000));

        try (var hadoopIO = new HadoopFileIO(new Configuration())) {
            var result = IcebergOrphanFileRemover.sweep(
                    table, new PrefixFileIO(hadoopIO), cutoff, "db.orphan_dry_run", true);
            assertThat(result.orphanCount()).isEqualTo(1);
            assertThat(result.deletedCount()).isZero();
        }
        assertThat(Files.exists(orphan)).isTrue();
    }
}

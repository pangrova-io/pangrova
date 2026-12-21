package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.system.PartitionsTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonAppendManifestClosureTest {
    @TempDir java.nio.file.Path directory;
    private final PaimonManifestClosure.Budget standard =
            new PaimonManifestClosure.Budget(16_000_000, 20, 100, 100, 100_000);

    private static void requireExactReplay(FileStoreTable table,
            Map<String, PaimonManifestClosure.DataFile> files) throws Exception {
        var snapshot = table.snapshotManager().latestSnapshot();
        var manifests = table.manifestListReader().read(snapshot.deltaManifestList());
        var active = List.copyOf(FileEntry.mergeEntries(PaimonFilesReadBinder.entries(table, manifests)));
        var groups = PaimonAcceptedManifestSource.groupFiles(table, active, files, true, () -> {});
        assertThat(groups.values().stream().flatMap(List::stream).toList())
                .containsExactlyInAnyOrderElementsOf(files.values());
        assertThatThrownBy(() -> PaimonAcceptedManifestSource.groupFiles(
                table, active.subList(1, active.size()), files, true, () -> {}))
                .isInstanceOf(java.io.IOException.class).hasMessageContaining("omitted verified DATA");
        var duplicate = new java.util.ArrayList<>(active);
        duplicate.set(0, active.get(1));
        assertThatThrownBy(() -> PaimonAcceptedManifestSource.groupFiles(table, duplicate, files, false, () -> {}))
                .isInstanceOf(java.io.IOException.class).hasMessageContaining("verified DATA membership");
        var changed = new java.util.HashMap<>(files);
        var file = files.values().iterator().next();
        changed.put(file.uri(), new PaimonManifestClosure.DataFile(file.uri(), file.bytes(), file.rows() + 1,
                file.schemaId(), file.partition(), file.bucket(), file.totalBuckets(), file.physicalFingerprint(),
                file.alignedObjects()));
        assertThatThrownBy(() -> PaimonAcceptedManifestSource.groupFiles(table, active, changed, false, () -> {}))
                .isInstanceOf(java.io.IOException.class).hasMessageContaining("verified DATA membership");
    }

    @Test
    void matchesEverySdkPartitionAndRejectsRedistributedRowsWithUnchangedGrandTotals() throws Exception {
        var io = new LocalFileIO();
        try (var catalog = new FileSystemCatalog(io, new Path(directory.toString()))) {
            catalog.createDatabase("db", true);
            var name = Identifier.create("db", "regions");
            catalog.createTable(name, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("region", DataTypes.STRING()).partitionKeys("region")
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("file-index.bloom-filter.columns", "id")
                    .option("file-index.in-manifest-threshold", "0 b").build(), false);
            var table = (FileStoreTable) catalog.getTable(name);
            var builder = table.newBatchWriteBuilder();
            try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
                writer.write(GenericRow.of(1, BinaryString.fromString("east")));
                writer.write(GenericRow.of(2, BinaryString.fromString("west")));
                writer.write(GenericRow.of(3, BinaryString.fromString("west")));
                writer.write(GenericRow.of(4, null));
                commit.commit(writer.prepareCommit());
            }
            var inventory = PaimonManifestClosure.inspectAppendSelection(table,
                    table.snapshotManager().latestSnapshot(), io, standard);
            assertThat(inventory.objects()).anyMatch(member -> member.uri().endsWith(".index"));
            assertThat(inventory.dataFiles()).hasSize(3);
            requireExactReplay(table, inventory.dataFiles());
            var coverage = PaimonCatalogSystemTables.partitionCoverage(table, inventory.dataFiles().values());
            var sdk = new PartitionsTable(table).newReadBuilder();
            try (var input = sdk.newRead().createReader(sdk.newScan().plan()).toCloseableIterator()) {
                int count = 0;
                while (input.hasNext()) {
                    var row = input.next();
                    var total = new PaimonCatalogSystemTables.PartitionTotals(row.getString(0).toString(),
                            row.getLong(1), row.getLong(2), row.getLong(3));
                    if (total.label().equals("region=east")) {
                        var swapped = new PaimonCatalogSystemTables.PartitionTotals(
                                total.label(), 2, total.bytes(), total.files());
                        assertThatThrownBy(() -> PaimonCatalogSystemTables.requirePartition(coverage, swapped))
                                .hasMessageContaining("retained manifest");
                    }
                    PaimonCatalogSystemTables.requirePartition(coverage, total);
                    assertThatThrownBy(() -> PaimonCatalogSystemTables.requirePartition(coverage, total))
                            .hasMessageContaining("retained manifest");
                    count++;
                }
                assertThat(count).isEqualTo(3);
                assertThat(coverage).isEmpty();
            }
        }
    }

    @Test
    void followsAnExactEarlierSnapshotThroughSdkManifestsWithoutListingOrNewerData() throws Exception {
        var io = new LocalFileIO();
        try (var catalog = new FileSystemCatalog(io, new Path(directory.toString()))) {
            var table = table(catalog);
            append(table, 10);
            var first = table.snapshotManager().latestSnapshot();
            append(table, 20);
            var second = table.snapshotManager().latestSnapshot();
            var firstPaths = walk(table, first, io, standard);
            var secondPaths = walk(table, second, io, standard);
            assertThat(firstPaths).extracting(CatalogObjectMembership.Required::uri).isSorted().doesNotHaveDuplicates();
            var firstFiles = firstPaths.stream().filter(x -> x.uri().endsWith(".parquet")).toList();
            var secondFiles = secondPaths.stream().filter(x -> x.uri().endsWith(".parquet")).toList();
            assertThat(firstFiles).hasSize(1);
            assertThat(secondFiles).hasSize(2).containsAll(firstFiles);
            for (var required : secondPaths) {
                java.nio.file.Path file = java.nio.file.Path.of(required.uri());
                assertThat(Files.isRegularFile(file)).isTrue();
                if (required.expectedBytes() >= 0) assertThat(Files.size(file)).isEqualTo(required.expectedBytes());
            }
            String oldMarker = firstPaths.stream().filter(x -> x.uri().contains("/manifest/manifest-")
                    && !x.uri().contains("/manifest/manifest-list-")).findFirst().orElseThrow().uri();
            Files.write(java.nio.file.Path.of(oldMarker), new byte[]{42});
            assertThatThrownBy(() -> walk(table, first, io, standard)).hasMessageContaining("stored length");
        }
    }

    @Test
    void stopsAtAnActualManifestMetadataBoundaryAndPreservesAnIndependentReopen() throws Exception {
        var observing = new AtomicBoolean();
        var cancelled = new AtomicBoolean();
        var manifestReads = new AtomicInteger();
        var io = new LocalFileIO() {
            @Override public org.apache.paimon.fs.FileStatus getFileStatus(Path path) throws java.io.IOException {
                var status = super.getFileStatus(path);
                if (observing.get() && path.getName().startsWith("manifest-")) cancelled.set(true);
                return status;
            }

            @Override public org.apache.paimon.fs.SeekableInputStream newInputStream(Path path)
                    throws java.io.IOException {
                if (observing.get() && path.getName().startsWith("manifest-")) manifestReads.incrementAndGet();
                return super.newInputStream(path);
            }
        };
        try (var catalog = new FileSystemCatalog(io, new Path(directory.toString()))) {
            var t = table(catalog);
            append(t, 10);
            append(t, 20);
            var snapshot = t.snapshotManager().latestSnapshot();
            var original = walk(t, snapshot, io, standard);
            observing.set(true);
            assertThatThrownBy(() -> PaimonManifestClosure.inspectAppendSelection(t, snapshot, io, standard,
                    () -> {
                        if (cancelled.get()) throw new IllegalStateException("qualification query closed");
                    })).hasMessageContaining("qualification query closed");
            assertThat(cancelled).isTrue();
            assertThat(manifestReads).hasValue(0);
            observing.set(false);
            assertThat(walk(t, snapshot, io, standard)).isEqualTo(original);
        }
    }

    @Test
    void failsClosedOnDifferentReaderAndEveryBudgetWithoutInventingAWholeTableFallback() throws Exception {
        var io = new LocalFileIO();
        try (var catalog = new FileSystemCatalog(io, new Path(directory.toString()))) {
            var t = table(catalog);
            append(t, 10);
            var s = t.snapshotManager().latestSnapshot();
            assertThatThrownBy(() -> walk(t, s, new LocalFileIO(), standard)).isInstanceOf(IllegalArgumentException.class);
            for (var low : List.of(new PaimonManifestClosure.Budget(1, 20, 100, 100, 100_000),
                    new PaimonManifestClosure.Budget(16_000_000, 1, 100, 100, 100_000),
                    new PaimonManifestClosure.Budget(16_000_000, 20, 1, 100, 100_000),
                    new PaimonManifestClosure.Budget(16_000_000, 20, 100, 1, 100_000),
                    new PaimonManifestClosure.Budget(16_000_000, 20, 100, 100, 1))) {
                assertThatThrownBy(() -> walk(t, s, io, low)).isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    @Test
    void aCallerCannotDisableBudgetChecksWithEffectivelyUnlimitedValues() {
        assertThatThrownBy(() -> new PaimonManifestClosure.Budget(Long.MAX_VALUE, Integer.MAX_VALUE,
                Integer.MAX_VALUE, Integer.MAX_VALUE, Long.MAX_VALUE)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsEveryUnqualifiedBlobOrExternalObjectDependencyDeclaredByTheCurrentSdk() {
        assertThat(PaimonManifestClosure.ordinaryStorage(new CoreOptions(new Options()))).isTrue();
        var unqualified = List.of(
                Map.of(CoreOptions.BLOB_FIELD.key(), "payload"),
                Map.of(CoreOptions.BLOB_DESCRIPTOR_FIELD.key(), "payload"),
                Map.of(CoreOptions.BLOB_VIEW_FIELD.key(), "payload"),
                Map.of(CoreOptions.VIDEO_FRAME_FIELD.key(), "payload"),
                Map.of(CoreOptions.BLOB_AS_DESCRIPTOR.key(), "true"),
                Map.of(CoreOptions.BLOB_DESCRIPTOR_SOURCE_TABLE.key(), "db.source"),
                Map.of(CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(), "file:///outside"),
                Map.of("blob.stored-descriptor-fields", "payload"),
                Map.of("blob-external-storage-field", "payload"),
                Map.of("blob-external-storage-path", "file:///outside"));
        for (var declaration : unqualified) {
            var options = new CoreOptions(Options.fromMap(declaration));
            assertThat(PaimonManifestClosure.ordinaryStorage(options)).as(declaration.toString()).isFalse();
        }
    }

    @Test
    void rejectsBlobViewBeforeOpeningTheOfficialSdkManifest() throws Exception {
        var io = new LocalFileIO();
        try (var catalog = new FileSystemCatalog(io, new Path(directory.toString()))) {
            catalog.createDatabase("db", true);
            var id = Identifier.create("db", "blob_view");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("payload", DataTypes.BLOB()).option("bucket", "-1")
                    .option("file.format", "parquet").option("row-tracking.enabled", "true")
                    .option("data-evolution.enabled", "true")
                    .option(CoreOptions.BLOB_VIEW_FIELD.key(), "payload").build(), false);
            var view = (FileStoreTable) catalog.getTable(id);
            var builder = view.newBatchWriteBuilder();
            try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
                writer.write(GenericRow.of(10L, null));
                commit.withOperation(Snapshot.Operation.WRITE);
                commit.commit(writer.prepareCommit());
            }
            var snapshot = view.snapshotManager().latestSnapshot();
            assertThat(view.coreOptions().blobViewField()).containsExactly("payload");
            assertThat(snapshot.totalRecordCount()).isOne();
            // This is a real SDK snapshot. Its declaration cannot turn into a partial ordinary-file selection.
            assertThatThrownBy(() -> walk(view, snapshot, io, standard))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Unqualified Paimon append manifest scope");
        }
    }

    private static List<CatalogObjectMembership.Required> walk(FileStoreTable t, org.apache.paimon.Snapshot s,
            LocalFileIO io, PaimonManifestClosure.Budget budget) throws Exception {
        var selection = PaimonManifestClosure.inspectAppend(t, s, io, budget);
        Iterable<CatalogObjectMembership.Required> rows = () -> selection;
        return StreamSupport.stream(rows.spliterator(), false).toList();
    }

    static FileStoreTable table(FileSystemCatalog catalog) throws Exception {
        catalog.createDatabase("db", true);
        var id = Identifier.create("db", "events");
        catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT()).option("bucket", "-1")
                .option("file.format", "parquet").option("manifest.merge-min-count", "1000").build(), false);
        return (FileStoreTable) catalog.getTable(id);
    }

    static void append(FileStoreTable t, long value) throws Exception {
        var builder = t.newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.write(GenericRow.of(value));
            commit.withOperation(Snapshot.Operation.WRITE);
            commit.commit(writer.prepareCommit());
        }
    }
}

package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.SnapshotRelation;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.index.SnapshotFileDelta;
import org.pangrova.connector.iceberg.index.IcebergSnapshotAwareMetadata;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Real SDK inventories and physical manifest reads across ordinary APPEND and manifest rewrite. */
class IcebergIndexManifestReuseIntegrationTest {
    private static final TableIdentifier NAME = TableIdentifier.of("db", "index_inputs");
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

    @TempDir Path warehouse;

    @Test
    void commonImmutableManifestsAreDecodedOnceAcrossSeparateInventories() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        verify(() -> {
            var catalog = new HadoopCatalog();
            catalog.setConf(new Configuration());
            catalog.initialize("index", Map.of(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toString(),
                    CatalogProperties.FILE_IO_IMPL, CountingFileIO.class.getName(),
                    CatalogProperties.IO_MANIFEST_CACHE_ENABLED, "false"));
            return catalog;
        });
    }

    static <C extends Catalog & SupportsNamespaces & AutoCloseable> void verify(Supplier<C> catalogs)
            throws Exception {
        try (var writer = catalogs.get(); var reader = catalogs.get()) {
            writer.createNamespace(Namespace.of("db"));
            var table = writer.buildTable(NAME, SCHEMA).withProperty("format-version", "2")
                    .withProperty("commit.manifest.min-count-to-merge", "1000").create();
            for (int i = 0; i < 3; i++) append(table, i);
            long base = table.currentSnapshot().snapshotId();
            append(table, 3);
            long target = table.currentSnapshot().snapshotId();
            var source = reader.loadTable(NAME);
            var io = (CountingFileIO) source.io();
            assertThat(reader.loadTable(NAME).io()).isSameAs(io);
            var metadata = new IcebergSnapshotAwareMetadata(reader, "db", "index_inputs");
            var baseManifests = manifestPaths(source, base);
            var targetManifests = manifestPaths(source, target);
            assertThat(baseManifests).hasSize(3);
            assertThat(targetManifests).hasSize(4).containsAll(baseManifests);
            var expectedBase = official(source, base);
            var expectedTarget = official(source, target);
            var expected = SnapshotFileDelta.between(expectedBase, expectedTarget);
            assertThat(expected.added()).hasSize(1);
            assertThat(expected.removed()).isEmpty();

            io.clear();
            metadata.listFilesAtSnapshot(Long.toString(base));
            metadata.listFilesAtSnapshot(Long.toString(target));
            var independent = io.counts(targetManifests);
            assertThat(independent.values()).allMatch(count -> count > 0);
            io.clear();
            var advance = metadata.observeAdvance(Long.toString(base), Long.toString(target));
            assertThat(advance.relation()).isEqualTo(SnapshotRelation.LEFT_ANCESTOR);
            assertThat(advance.targetFiles()).containsExactlyInAnyOrderElementsOf(expectedTarget.values());
            assertThat(advance.delta()).isEqualTo(expected);
            var shared = io.counts(targetManifests);
            for (var manifest : targetManifests) {
                long count = independent.get(manifest);
                assertThat(shared.get(manifest)).isEqualTo(baseManifests.contains(manifest) ? count / 2 : count);
            }
            assertThat(shared.values().stream().mapToLong(Long::longValue).sum())
                    .isLessThan(independent.values().stream().mapToLong(Long::longValue).sum());

            io.clear();
            assertThat(metadata.diffFiles(Long.toString(base), Long.toString(target))).isEqualTo(expected);
            assertThat(io.counts(targetManifests)).isEqualTo(shared);

            table.rewriteManifests().rewriteIf(manifest -> true).commit();
            long rewritten = table.currentSnapshot().snapshotId();
            var rewrittenTable = reader.loadTable(NAME);
            assertThat(official(rewrittenTable, rewritten)).isEqualTo(expectedTarget);
            var rewrite = metadata.observeAdvance(Long.toString(target), Long.toString(rewritten));
            assertThat(rewrite.relation()).isEqualTo(SnapshotRelation.LEFT_ANCESTOR);
            assertThat(rewrite.targetFiles()).containsExactlyInAnyOrderElementsOf(expectedTarget.values());
            assertThat(rewrite.delta().added()).isEmpty();
            assertThat(rewrite.delta().removed()).isEmpty();
        }
    }

    private static Set<String> manifestPaths(Table table, long snapshot) {
        var result = new HashSet<String>();
        for (var manifest : table.snapshot(snapshot).dataManifests(table.io())) result.add(manifest.path());
        return Set.copyOf(result);
    }

    private static Map<String, SnapshotDataFile> official(Table table, long snapshot) throws IOException {
        var result = new HashMap<String, SnapshotDataFile>();
        try (var files = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var file : files) {
                var data = file.file();
                var location = data.location();
                assertThat(result.put(location, new SnapshotDataFile(location, data.recordCount(),
                        data.fileSizeInBytes(), data.format().name().toLowerCase(java.util.Locale.ROOT)))).isNull();
            }
        }
        return result;
    }

    private static void append(Table table, long id) throws IOException {
        var writer = Parquet.writeData(table.io().newOutputFile(
                table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                .forTable(table).schema(SCHEMA).withSpec(table.spec())
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            var row = GenericRecord.create(SCHEMA);
            row.setField("id", id);
            writer.write(row);
        }
        table.newFastAppend().appendFile(writer.toDataFile()).commit();
    }

    /** Counts actual filesystem streams rather than counting planned SDK reader objects. */
    public static final class CountingFileIO extends HadoopFileIO {
        private final Map<String, AtomicLong> opened = new ConcurrentHashMap<>();

        @Override public InputFile newInputFile(String path) { return count(super.newInputFile(path)); }
        @Override public InputFile newInputFile(String path, long length) {
            return count(super.newInputFile(path, length));
        }

        private InputFile count(InputFile input) {
            return new InputFile() {
                @Override public long getLength() { return input.getLength(); }
                @Override public String location() { return input.location(); }
                @Override public boolean exists() { return input.exists(); }
                @Override public SeekableInputStream newStream() {
                    opened.computeIfAbsent(input.location(), ignored -> new AtomicLong()).incrementAndGet();
                    return input.newStream();
                }
            };
        }

        void clear() { opened.clear(); }

        Map<String, Long> counts(Set<String> paths) {
            var counts = new HashMap<String, Long>();
            for (var path : paths) counts.put(path, opened.getOrDefault(path, new AtomicLong()).get());
            return Map.copyOf(counts);
        }
    }
}

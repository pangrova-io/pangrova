package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.BlobMetadata;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.GenericBlobMetadata;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.puffin.Blob;
import org.apache.iceberg.puffin.Puffin;
import org.apache.iceberg.puffin.StandardBlobTypes;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real SDK snapshot metadata, manifest and Puffin files; no data rows need to be opened for statistics. */
class IcebergPuffinStatisticsTest {
    private static final String THETA = StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1;

    // Official DataSketches serialization v3, UpdateSketch.builder().setP(.5f),
    // updates 0..1 and 0..6 respectively, compact().getEstimate() == 4 and 12.
    // Literal captured SDK output deliberately avoids introducing a test-only sketch library.
    private static final String NDV_FOUR = "03030300001acc93020000000000803f0000000000000040"
            + "15f97dcbbd86a105e56b61eec8804420";
    private static final String NDV_TWELVE = "03030300001acc93060000000000803f0000000000000040"
            + "15f97dcbbd86a10540de2ee1c9db3d08fe162113fb98bc10bd3273724691cc14c397fc1281709d1ee56b61eec8804420";
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "a", Types.LongType.get()),
            Types.NestedField.required(2, "b", Types.LongType.get()),
            Types.NestedField.required(3, "c", Types.LongType.get()));

    @Test
    void selectsOriginalSnapshotBlobRatherThanFirstFieldMatch() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.store(List.of(
                    blob(fixture.older, 1, NDV_FOUR),
                    blob(fixture.selected, 1, NDV_TWELVE)), Function.identity());
            assertEquals(12, fixture.ndv("a"));
        }
    }

    @Test
    void readsAllSelectedFieldsUsingOneStreamAndOneFooter() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.store(List.of(
                    blob(fixture.selected, 1, NDV_TWELVE),
                    blob(fixture.selected, 2, NDV_FOUR),
                    blob(fixture.selected, 3, NDV_TWELVE)), Function.identity());
            var stats = IcebergStatisticsCollector.collectColumnStatistics(fixture.selected, fixture.observedTable());
            assertEquals(12, stats.get("a").ndv());
            assertEquals(4, stats.get("b").ndv());
            assertEquals(12, stats.get("c").ndv());
            assertAll(
                    () -> assertEquals(1, fixture.io.streams.get(), "one Puffin stream"),
                    () -> assertEquals(1, fixture.io.footerReads.get(), "one full Puffin footer read"));
        }
    }

    @Test
    void rejectsWrongSequenceAndWrongPropertiesWithoutHidingUnrelatedField() throws Exception {
        try (var fixture = new Fixture()) {
            var selected = fixture.selected;
            fixture.store(List.of(
                    new Blob(THETA, List.of(1), selected.snapshotId(), selected.sequenceNumber() + 1,
                            sketch(NDV_FOUR)),
                    new Blob(THETA, List.of(2), selected.snapshotId(), selected.sequenceNumber(),
                            sketch(NDV_FOUR), null, Map.of("sample", "other")),
                    blob(selected, 3, NDV_TWELVE)), actual -> List.of(
                    declaration(selected, 1, Map.of()), declaration(selected, 2, Map.of("sample", "expected")),
                    actual.get(2)));
            var stats = fixture.statistics();
            assertEquals(-1, stats.get("a").ndv());
            assertEquals(-1, stats.get("b").ndv());
            assertEquals(12, stats.get("c").ndv());
        }
    }

    @Test
    void ambiguousFooterOffsetsCannotBeChosenArbitrarily() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.store(List.of(
                    blob(fixture.selected, 1, NDV_FOUR),
                    blob(fixture.selected, 1, NDV_TWELVE),
                    blob(fixture.selected, 2, NDV_TWELVE)), actual -> List.of(actual.get(0), actual.get(2)));
            var stats = fixture.statistics();
            assertEquals(-1, stats.get("a").ndv());
            assertEquals(12, stats.get("b").ndv());
        }
    }

    @Test
    void duplicateSelectedDeclarationsAreUnknown() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.store(List.of(
                    blob(fixture.selected, 1, NDV_FOUR),
                    blob(fixture.selected, 1, NDV_TWELVE),
                    blob(fixture.selected, 2, NDV_TWELVE)), Function.identity());
            var stats = fixture.statistics();
            assertEquals(-1, stats.get("a").ndv());
            assertEquals(12, stats.get("b").ndv());
        }
    }

    @Test
    void positiveEmbeddedNdvReliesOnNoPuffinRead() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.store(List.of(blob(fixture.selected, 1, NDV_FOUR)),
                    actual -> List.of(declaration(fixture.selected, 1, Map.of("ndv", "4"))));
            assertEquals(4, fixture.ndv("a"));
            assertEquals(0, fixture.io.streams.get());
        }
    }

    @Test
    void unreadableSketchLeavesOtherFieldsUsable() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.store(List.of(
                    new Blob(THETA, List.of(1), fixture.selected.snapshotId(), fixture.selected.sequenceNumber(),
                            ByteBuffer.wrap(new byte[]{1, 2, 3})),
                    blob(fixture.selected, 2, NDV_TWELVE)), Function.identity());
            var stats = fixture.statistics();
            assertEquals(-1, stats.get("a").ndv());
            assertEquals(12, stats.get("b").ndv());
            assertEquals(1, fixture.io.streams.get());
        }
    }

    @Test
    void failedExtentReadDoesNotPreventSubsequentSelectedExtent() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.store(List.of(
                    blob(fixture.selected, 1, NDV_FOUR),
                    blob(fixture.selected, 2, NDV_TWELVE)), Function.identity());
            fixture.io.failFirstExtent = true;
            var stats = fixture.statistics();
            assertTrue(fixture.io.extentFailed.get(), "actual selected extent I/O failed");
            assertEquals(-1, stats.get("a").ndv());
            assertEquals(12, stats.get("b").ndv());
            assertEquals(1, fixture.io.streams.get());
        }
    }

    @Test
    void zeroEmbeddedNdvIsKnownWithoutOpeningPuffin() throws Exception {
        try (var fixture = new Fixture()) {
            // A genuine DataSketches v3 empty compact image is eight bytes long.
            fixture.store(List.of(
                    embedded(fixture.selected, 1, "01030300001ecc93", "0"),
                    embedded(fixture.selected, 2, NDV_FOUR, "4")), Function.identity());
            var planning = IcebergPuffinStatistics.read(fixture.observedTable(), fixture.selected, false);
            var detailed = fixture.statistics();
            assertAll(
                    () -> assertEquals(Map.of(1, 0L, 2, 4L), planning),
                    () -> assertEquals(0, detailed.get("a").ndv()),
                    () -> assertEquals(4, detailed.get("b").ndv()),
                    () -> assertEquals(0, fixture.io.streams.get()));
        }
    }

    @Test
    void acceptsDecimalLeadingZerosAndSignedLongBoundary() throws Exception {
        try (var fixture = new Fixture()) {
            // Exercise the declared property representation boundaries, not cardinality of data rows.
            fixture.store(List.of(
                    embedded(fixture.selected, 1, NDV_FOUR, "0004"),
                    embedded(fixture.selected, 2, NDV_FOUR, Long.toString(Long.MAX_VALUE))),
                    Function.identity());
            assertEquals(Map.of(1, 4L, 2, Long.MAX_VALUE),
                    IcebergPuffinStatistics.read(fixture.observedTable(), fixture.selected, false));
            assertEquals(0, fixture.io.streams.get());
        }
    }

    @Test
    void nonDecimalAndOverflowPropertiesRemainUnknown() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.store(List.of(
                    embedded(fixture.selected, 1, NDV_FOUR, "+4"),
                    embedded(fixture.selected, 2, NDV_FOUR, "\uFF14"),
                    embedded(fixture.selected, 3, NDV_FOUR, "9223372036854775808")), Function.identity());
            assertMalformedPropertiesAreUnknown(fixture);
        }
    }

    @Test
    void negativeBlankAndWhitespacePropertiesRemainUnknown() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.store(List.of(
                    embedded(fixture.selected, 1, NDV_FOUR, "-1"),
                    embedded(fixture.selected, 2, NDV_FOUR, ""),
                    embedded(fixture.selected, 3, NDV_FOUR, " 4 ")), Function.identity());
            assertMalformedPropertiesAreUnknown(fixture);
        }
    }

    private static void assertMalformedPropertiesAreUnknown(Fixture fixture) {
        var planning = IcebergPuffinStatistics.read(fixture.observedTable(), fixture.selected, false);
        var detailed = fixture.statistics();
        assertAll(
                () -> assertEquals(Map.of(), planning),
                () -> assertEquals(-1, detailed.get("a").ndv()),
                () -> assertEquals(-1, detailed.get("b").ndv()),
                () -> assertEquals(-1, detailed.get("c").ndv()),
                () -> assertEquals(0, fixture.io.streams.get()));
    }

    private static Blob embedded(Snapshot snapshot, int field, String sketchBytes, String property) {
        return new Blob(THETA, List.of(field), snapshot.snapshotId(), snapshot.sequenceNumber(),
                sketch(sketchBytes), null, Map.of("ndv", property));
    }

    private static ByteBuffer sketch(String encoded) {
        return ByteBuffer.wrap(HexFormat.of().parseHex(encoded));
    }

    private static Blob blob(Snapshot snapshot, int field, String estimate) {
        return new Blob(THETA, List.of(field), snapshot.snapshotId(), snapshot.sequenceNumber(), sketch(estimate));
    }

    private static BlobMetadata declaration(Snapshot snapshot, int field, Map<String, String> properties) {
        return new GenericBlobMetadata(THETA, snapshot.snapshotId(), snapshot.sequenceNumber(), List.of(field), properties);
    }

    private static final class Fixture implements AutoCloseable {
        private final InMemoryCatalog catalog = new InMemoryCatalog();
        private final Table table;
        private final Snapshot older;
        private final Snapshot selected;
        private final CountingFileIO io;

        Fixture() {
            catalog.initialize("statistics", Map.of("warehouse", "memory://statistics/" + UUID.randomUUID()));
            catalog.createNamespace(Namespace.of("db"));
            table = catalog.createTable(TableIdentifier.of("db", "t"), SCHEMA, PartitionSpec.unpartitioned(),
                    Map.of("format-version", "2"));
            older = append("first");
            selected = append("second");
            io = new CountingFileIO(table.io(), table.location() + "/metadata/stats.puffin");
        }

        private Snapshot append(String name) {
            table.newAppend().appendFile(DataFiles.builder(table.spec())
                    .withPath(table.location() + "/data/" + name + ".parquet")
                    .withFileSizeInBytes(128).withRecordCount(12).build()).commit();
            table.refresh();
            return table.currentSnapshot();
        }

        void store(List<Blob> blobs, Function<List<BlobMetadata>, List<BlobMetadata>> declarations) throws IOException {
            var writer = Puffin.write(table.io().newOutputFile(io.path)).build();
            try (writer) {
                blobs.forEach(writer::add);
            }
            io.footerOffset = writer.fileSize() - writer.footerSize();
            io.firstExtentOffset = writer.writtenBlobsMetadata().get(0).offset();
            var actual = GenericBlobMetadata.from(writer.writtenBlobsMetadata());
            table.updateStatistics().setStatistics(new GenericStatisticsFile(selected.snapshotId(), io.path,
                    writer.fileSize(), writer.footerSize(), declarations.apply(actual))).commit();
            table.refresh();
        }

        Table observedTable() {
            var original = (BaseTable) table;
            return new BaseTable(original.operations(), original.name()) {
                @Override
                public FileIO io() {
                    return io;
                }
            };
        }

        Map<String, org.pangrova.connector.api.metadata.table.TableStatistics.ColumnStatistics> statistics() {
            return IcebergStatisticsCollector.collectColumnStatistics(selected, observedTable());
        }

        long ndv(String field) {
            return statistics().get(field).ndv();
        }

        @Override
        public void close() throws IOException {
            catalog.close();
        }
    }

    private static final class CountingFileIO implements FileIO {
        private final FileIO delegate;
        private final String path;
        private final AtomicInteger streams = new AtomicInteger();
        private final AtomicInteger footerReads = new AtomicInteger();
        private final AtomicBoolean extentFailed = new AtomicBoolean();
        private long footerOffset;
        private long firstExtentOffset;
        private boolean failFirstExtent;

        CountingFileIO(FileIO delegate, String path) {
            this.delegate = delegate;
            this.path = path;
        }

        @Override
        public InputFile newInputFile(String location) {
            InputFile original = delegate.newInputFile(location);
            if (!path.equals(location)) return original;
            return new InputFile() {
                @Override
                public long getLength() {
                    return original.getLength();
                }

                @Override
                public SeekableInputStream newStream() {
                    streams.incrementAndGet();
                    var stream = original.newStream();
                    return new SeekableInputStream() {
                        @Override
                        public long getPos() throws IOException {
                            return stream.getPos();
                        }

                        @Override
                        public void seek(long offset) throws IOException {
                            if (offset == footerOffset) footerReads.incrementAndGet();
                            if (failFirstExtent && offset == firstExtentOffset
                                    && extentFailed.compareAndSet(false, true)) {
                                throw new IOException("test selected extent read failure");
                            }
                            stream.seek(offset);
                        }

                        @Override
                        public int read() throws IOException {
                            return stream.read();
                        }

                        @Override
                        public int read(byte[] bytes, int offset, int length) throws IOException {
                            return stream.read(bytes, offset, length);
                        }

                        @Override
                        public void close() throws IOException {
                            stream.close();
                        }
                    };
                }

                @Override
                public String location() {
                    return original.location();
                }

                @Override
                public boolean exists() {
                    return original.exists();
                }
            };
        }

        @Override
        public OutputFile newOutputFile(String location) {
            return delegate.newOutputFile(location);
        }

        @Override
        public void deleteFile(String location) {
            delegate.deleteFile(location);
        }
    }
}

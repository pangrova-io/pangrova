package org.pangrova.connector.paimon.write;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.format.FileFormatFactory;
import org.apache.paimon.format.SupportsDirectWrite;
import org.apache.paimon.format.lance.LanceFileFormatFactory;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.NativePhysicalFileAllocation;
import org.pangrova.connector.api.metadata.NativePhysicalFileReceipt;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertAll;

/** Real Paimon SDK FileIO and a closed SDK-authored Lance physical file. */
class PaimonPhysicalObjectVerifierTest {
    @TempDir Path directory;

    @ParameterizedTest
    @ValueSource(ints = {3, 7, 65536})
    void encodingAndDigestComeFromOneSequentialBody(int readWindow) throws Exception {
        var fixture = fixture();
        var io = new ObservedFileIo(fixture.file(), readWindow, -1);
        var table = fixture.table(io);
        io.reset();
        PaimonPhysicalObjectVerifier.verify(table, fixture.receipt());
        assertCompleteBody(io, fixture.receipt().metrics().sizeBytes());
    }

    @Test
    void rejectsEncodingMismatchAfterTheSameCompleteBody() throws Exception {
        var fixture = fixture();
        var original = fixture.receipt();
        var metrics = original.metrics();
        var differentEncoding = new NativePhysicalFileReceipt(original.allocation(),
                new NativePhysicalFileReceipt.Metrics(metrics.sizeBytes(), metrics.physicalRows(), metrics.schemaId(),
                        metrics.encodingMajor(), metrics.encodingMinor() + 1, metrics.minSequence(), metrics.maxSequence()),
                original.objectSha256(), original.columns());
        var io = new ObservedFileIo(fixture.file(), 7, -1);
        var table = fixture.table(io);
        io.reset();
        assertThatThrownBy(() -> PaimonPhysicalObjectVerifier.verify(table, differentEncoding))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("encoding differs");
        assertCompleteBody(io, metrics.sizeBytes());
    }

    @Test
    void rejectsDigestMismatchAfterTheSameCompleteBody() throws Exception {
        var fixture = fixture();
        var original = fixture.receipt();
        var metrics = original.metrics();
        byte[] differentDigest = original.objectSha256();
        differentDigest[0] ^= 1;
        var wrongChecksum = new NativePhysicalFileReceipt(original.allocation(), metrics,
                differentDigest, original.columns());
        var io = new ObservedFileIo(fixture.file(), 7, -1);
        var table = fixture.table(io);
        io.reset();
        assertThatThrownBy(() -> PaimonPhysicalObjectVerifier.verify(table, wrongChecksum))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("checksum differs");
        assertCompleteBody(io, metrics.sizeBytes());
    }

    @Test
    void rejectsRealPrematureEofAfterOriginalSizeObservationAndClosesSdkStream() throws Exception {
        var fixture = fixture();
        long shortened = fixture.receipt().metrics().sizeBytes() - 3;
        var io = new ObservedFileIo(fixture.file(), 7, shortened);
        var table = fixture.table(io);
        io.reset();
        assertThatThrownBy(() -> PaimonPhysicalObjectVerifier.verify(table, fixture.receipt()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("checksum differs");
        assertCompleteBody(io, shortened);
        assertThat(Files.size(fixture.file())).isEqualTo(shortened);
    }

    private Fixture fixture() throws Exception {
        Options options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            var id = Identifier.create("db", "physical_verifier");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .option("bucket", "1").option("bucket-key", "id").option("file.format", "lance").build(), false);
            var table = (FileStoreTable) catalog.getTable(id);
            var file = directory.resolve("actual-closed.lance");
            var physical = new org.apache.paimon.fs.Path(file.toString());
            var format = new LanceFileFormatFactory().create(
                    new FileFormatFactory.FormatContext(new Options(), 2, 2));
            var type = RowType.of(DataTypes.BIGINT());
            try (var writer = ((SupportsDirectWrite) format.createWriterFactory(type))
                    .create(new LocalFileIO(), physical, "")) {
                writer.addElement(GenericRow.of(7L));
                writer.addElement(GenericRow.of(8L));
            }
            byte[] bytes = Files.readAllBytes(file);
            var footer = ByteBuffer.wrap(bytes, bytes.length - 8, 8).order(ByteOrder.LITTLE_ENDIAN);
            int major = Short.toUnsignedInt(footer.getShort());
            int minor = Short.toUnsignedInt(footer.getShort());
            assertThat(footer.getInt()).isEqualTo(0x434e414c);  // actual LANC footer bytes
            var allocation = new NativePhysicalFileAllocation(new NativePhysicalFileAllocation.Location(
                    physical.toString(), file.getFileName().toString(), "APPEND"), new byte[0], 0, 0,
                    -1, Sha256Digests.sha256().digest(new byte[0]), new byte[0]);
            var receipt = new NativePhysicalFileReceipt(allocation, new NativePhysicalFileReceipt.Metrics(
                    bytes.length, 2, table.schema().id(), major, minor, 0, 1),
                    Sha256Digests.sha256().digest(bytes), List.of());
            return new Fixture(file, table.location(), table.schema(), receipt);
        }
    }

    private static void assertCompleteBody(ObservedFileIo io, long bytes) {
        assertAll(() -> assertThat(io.opens).isEqualTo(1),
                () -> assertThat(io.closes).isEqualTo(1),
                () -> assertThat(io.seeks).isZero(),
                () -> assertThat(io.bytesRead).isEqualTo(bytes));
    }

    private record Fixture(Path file, org.apache.paimon.fs.Path tableLocation,
                           org.apache.paimon.schema.TableSchema schema, NativePhysicalFileReceipt receipt) {
        FileStoreTable table(LocalFileIO io) {
            return FileStoreTableFactory.create(io, tableLocation, schema);
        }
    }

    /** Measures calls around the actual SDK local stream, including real filesystem EOF. */
    private static final class ObservedFileIo extends LocalFileIO {
        private final Path file;
        private final int readWindow;
        private final long truncateTo;
        private int opens;
        private int closes;
        private int seeks;
        private long bytesRead;

        private ObservedFileIo(Path file, int readWindow, long truncateTo) {
            this.file = file;
            this.readWindow = readWindow;
            this.truncateTo = truncateTo;
        }

        private void reset() {
            opens = 0;
            closes = 0;
            seeks = 0;
            bytesRead = 0;
        }

        @Override
        public SeekableInputStream newInputStream(org.apache.paimon.fs.Path path) throws IOException {
            var stream = super.newInputStream(path);
            if (!path.toString().equals(file.toString())) return stream;
            opens++;
            return new SeekableInputStream() {
                private boolean firstRead = true;

                private void prepareRead() throws IOException {
                    if (!firstRead) return;
                    firstRead = false;
                    if (truncateTo >= 0) {
                        try (var channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
                            channel.truncate(truncateTo);
                        }
                    }
                }

                @Override
                public void seek(long offset) throws IOException {
                    seeks++;
                    stream.seek(offset);
                }

                @Override
                public long getPos() throws IOException {
                    return stream.getPos();
                }

                @Override
                public int read() throws IOException {
                    prepareRead();
                    int value = stream.read();
                    if (value >= 0) bytesRead++;
                    return value;
                }

                @Override
                public int read(byte[] buffer, int offset, int length) throws IOException {
                    prepareRead();
                    int count = stream.read(buffer, offset, Math.min(readWindow, length));
                    if (count > 0) bytesRead += count;
                    return count;
                }

                @Override
                public void close() throws IOException {
                    closes++;
                    stream.close();
                }
            };
        }
    }
}

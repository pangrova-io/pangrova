package org.pangrova.connector.iceberg.fs;

import org.apache.iceberg.Files;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The cursor owns the actual SDK iterable/decoder even when its data stream is already closed. */
class IcebergColumnCursorOwnershipTest {
    @TempDir Path directory;

    enum Completion { EARLY, EXHAUSTED, CLOSE_FAILURE }

    @ParameterizedTest
    @EnumSource(Completion.class)
    void closesActualParquetIterableExactlyOnce(Completion completion) throws Exception {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        var file = directory.resolve("actual.parquet").toFile();
        try (var writer = Parquet.write(Files.localOutput(file)).schema(schema)
                .createWriterFunc(GenericParquetWriter::create).build()) {
            for (long value : List.of(11L, 22L, 33L)) {
                var row = GenericRecord.create(schema);
                row.setField("id", value);
                writer.add(row);
            }
        }
        CloseableIterable<Record> actual = Parquet.read(Files.localInput(file)).project(schema)
                .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(schema, fileSchema)).build();
        var closed = new AtomicInteger();
        CloseableIterable<Record> observed = new CloseableIterable<>() {
            @Override public CloseableIterator<Record> iterator() { return actual.iterator(); }
            @Override public void close() throws IOException {
                actual.close();
                closed.incrementAndGet();
                if (completion == Completion.CLOSE_FAILURE) throw new IOException("SDK close failed");
            }
        };
        try (var cursor = IcebergColumnProjection.createRecordIterator(observed, List.of(new int[] {0}))) {
            assertThat(cursor.next()).containsExactly(11L);
            assertThat(closed.get()).isZero();
            assertThat(cursor.isDrained()).isFalse();
            if (completion == Completion.EARLY) {
                cursor.close();
            } else if (completion == Completion.EXHAUSTED) {
                var remaining = new ArrayList<List<Comparable<?>>>();
                cursor.forEachRemaining(remaining::add);
                assertThat(remaining).containsExactly(List.of(22L), List.of(33L));
            } else {
                assertThat(cursor.next()).containsExactly(22L);
                assertThat(cursor.next()).containsExactly(33L);
                assertThatThrownBy(cursor::hasNext).isInstanceOf(UncheckedIOException.class)
                        .hasCauseInstanceOf(IOException.class);
            }
            assertThat(closed.get()).isOne();
            assertThat(cursor.isDrained()).isEqualTo(completion != Completion.CLOSE_FAILURE);
            assertThat(cursor.hasNext()).isFalse();
            cursor.close();
            assertThat(cursor.isDrained()).isEqualTo(completion != Completion.CLOSE_FAILURE);
            assertThatThrownBy(cursor::next).isInstanceOf(java.util.NoSuchElementException.class);
        }
        assertThat(closed.get()).isOne();
    }
}

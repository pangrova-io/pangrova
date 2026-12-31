package org.pangrova.testing.integration.e2e.speculation;

import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.schema.MessageType;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

/** Verifies the original non-null ANN fixtures independently of the Native locator/rescore reader. */
final class OriginalAnnPhysicalRows {
    private OriginalAnnPhysicalRows() {}

    static void verify(Path parquet, Path raw, Path locators, long rows) throws IOException {
        var vectors = new ArrayList<int[]>();
        try (var reader = ParquetFileReader.open(new LocalInputFile(parquet))) {
            var full = reader.getFileMetaData().getSchema();
            var projection = new MessageType(full.getName(), full.getType("embedding"));
            reader.setRequestedSchema(projection);
            var columns = new ColumnIOFactory().getColumnIO(projection, full);
            for (;;) {
                try (var pages = reader.readNextRowGroup()) {
                    if (pages == null) break;
                    var records = columns.getRecordReader(pages, new GroupRecordConverter(projection));
                    for (long i = 0; i < pages.getRowCount(); i++) {
                        var row = records.read();
                        assertThat(row.getFieldRepetitionCount(0)).isOne();
                        var elements = row.getGroup(0, 0);
                        int[] bits = new int[elements.getFieldRepetitionCount(0)];
                        for (int d = 0; d < bits.length; d++) {
                            var element = elements.getGroup(0, d);
                            assertThat(element.getFieldRepetitionCount(0)).isOne();
                            bits[d] = Float.floatToRawIntBits(element.getFloat(0, 0));
                        }
                        vectors.add(bits);
                    }
                }
            }
        }
        assertThat(rows).isPositive().isEqualTo(vectors.size());
        int dimension = vectors.get(0).length;
        assertThat(dimension).isPositive();
        assertThat(Files.size(raw)).isEqualTo(Math.multiplyExact(rows, dimension * (long) Float.BYTES));
        assertThat(Files.size(locators)).isEqualTo(Math.addExact(24, Math.multiplyExact(rows, Long.BYTES)));
        try (var positions = new DataInputStream(new BufferedInputStream(Files.newInputStream(locators)));
                var coordinates = new DataInputStream(new BufferedInputStream(Files.newInputStream(raw)))) {
            assertThat(positions.readNBytes(8)).containsExactly("PGRVLOC2".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            assertThat(Integer.reverseBytes(positions.readInt())).isOne(); // schema v1
            assertThat(Integer.reverseBytes(positions.readInt())).isOne(); // physical row position
            assertThat(Long.reverseBytes(positions.readLong())).isEqualTo(rows);
            boolean[] seen = new boolean[vectors.size()];
            int[] actual = new int[dimension];
            for (long node = 0; node < rows; node++) {
                long position = Long.reverseBytes(positions.readLong());
                assertThat(position).isBetween(0L, rows - 1);
                int ordinal = (int) position;
                assertThat(seen[ordinal]).as("physical position %s duplicated", position).isFalse();
                seen[ordinal] = true;
                for (int d = 0; d < dimension; d++) actual[d] = Integer.reverseBytes(coordinates.readInt());
                assertThat(Arrays.equals(actual, vectors.get(ordinal)))
                        .as("Native node %s differs from original Parquet physical row %s", node, position).isTrue();
            }
            assertThat(positions.read()).isEqualTo(-1);
            assertThat(coordinates.read()).isEqualTo(-1);
        }
    }
}

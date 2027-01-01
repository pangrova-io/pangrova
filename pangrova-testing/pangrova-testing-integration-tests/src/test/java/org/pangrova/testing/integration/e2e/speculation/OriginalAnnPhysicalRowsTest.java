package org.pangrova.testing.integration.e2e.speculation;

import org.apache.iceberg.Schema;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.io.LocalInputFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OriginalAnnPhysicalRowsTest {
    @Test
    void validatesPermutedOriginalPositionsAndRejectsSwappedVectorsAcrossRowGroups(@TempDir Path root)
            throws Exception {
        var source = root.resolve("source.parquet");
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.required(2, "embedding", Types.ListType.ofRequired(3, Types.FloatType.get())));
        try (var output = Parquet.write(org.apache.iceberg.Files.localOutput(source.toFile())).schema(schema)
                .set(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, "1")
                .set(TableProperties.PARQUET_ROW_GROUP_CHECK_MIN_RECORD_COUNT, "1")
                .set(TableProperties.PARQUET_ROW_GROUP_CHECK_MAX_RECORD_COUNT, "1")
                .createWriterFunc(GenericParquetWriter::create).build()) {
            for (int id = 0; id < 8; id++) {
                var row = GenericRecord.create(schema);
                row.setField("id", 100L + id);
                row.setField("embedding", List.of((float) id, (float) (10 - id)));
                output.add(row);
            }
        }
        try (var reader = ParquetFileReader.open(new LocalInputFile(source))) {
            assertThat(reader.getRowGroups()).hasSizeGreaterThan(1);
        }
        var order = new int[] {7, 1, 6, 0, 3, 4, 5, 2};
        var positions = ByteBuffer.allocate(24 + Long.BYTES * order.length).order(ByteOrder.LITTLE_ENDIAN);
        positions.put("PGRVLOC2".getBytes(java.nio.charset.StandardCharsets.US_ASCII))
                .putInt(1).putInt(1).putLong(order.length);
        var coordinates = ByteBuffer.allocate(2 * Float.BYTES * order.length).order(ByteOrder.LITTLE_ENDIAN);
        for (int position : order) {
            positions.putLong(position);
            coordinates.putFloat(position).putFloat(10 - position);
        }
        Path locator = Files.write(root.resolve("positions"), positions.array());
        Path raw = Files.write(root.resolve("raw"), coordinates.array());
        OriginalAnnPhysicalRows.verify(source, raw, locator, 8);

        // Identical vector population and file length; only two row associations are exchanged.
        coordinates.putFloat(0, 1).putFloat(4, 9).putFloat(8, 7).putFloat(12, 3);
        Files.write(raw, coordinates.array());
        assertThatThrownBy(() -> OriginalAnnPhysicalRows.verify(source, raw, locator, 8))
                .isInstanceOf(AssertionError.class).hasMessageContaining("physical row 7");
    }
}

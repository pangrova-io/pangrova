package org.pangrova.testing.integration.e2e.speculation;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.WriteParams;
import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests the acceptance oracle independently of the production Worker assembly. */
class LanceBtreeRowsOracleTest {
    private static final Map<Long, Long> FIRST = Map.of(1L, 10L, 2L, 22L);
    private static final Map<Long, Long> ALL = Map.of(1L, 10L, 2L, 22L, 3L, 30L, 4L, 40L);

    @Test
    void checksEitherRosterThroughTheOfficialSdk(@TempDir Path root) throws Exception {
        for (var scores : List.of(FIRST, ALL)) {
            var path = write(root.resolve("table-" + scores.size()), scores);
            var rows = LanceBtreeRowsOracle.read(path, 1, scores);
            assertThat(rows).containsOnlyKeys(scores.keySet());
            assertThat(rows.values()).extracting(LanceBtreeRowsOracle.Row::stableId).doesNotHaveDuplicates();
        }
    }

    @Test
    void rejectsMissingMembershipAndWrongValues(@TempDir Path root) throws Exception {
        var path = write(root.resolve("table"), ALL);
        assertThatThrownBy(() -> LanceBtreeRowsOracle.read(path, 1, FIRST)).isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> LanceBtreeRowsOracle.read(path, 1, Map.of(1L, 10L, 2L, 22L, 3L, 31L, 4L, 40L)))
                .isInstanceOf(AssertionError.class);
    }

    private static Path write(Path path, Map<Long, Long> scores) throws Exception {
        try (var allocator = new RootAllocator(32L << 20);
                var ids = new BigIntVector("id", allocator);
                var values = new BigIntVector("score", allocator);
                var payload = new BigIntVector("payload", allocator);
                var root = VectorSchemaRoot.of(ids, values, payload);
                var bytes = new ByteArrayOutputStream();
                var writer = new ArrowStreamWriter(root, null, bytes)) {
            root.allocateNew();
            for (int row = 0; row < scores.size(); row++) {
                long id = row + 1L;
                ids.setSafe(row, id);
                values.setSafe(row, scores.get(id));
                payload.setSafe(row, 100L);
            }
            root.setRowCount(scores.size());
            writer.start();
            writer.writeBatch();
            writer.end();
            try (var reader = new ArrowStreamReader(new ByteArrayInputStream(bytes.toByteArray()), allocator);
                    var stream = ArrowArrayStream.allocateNew(allocator)) {
                Data.exportArrayStream(allocator, reader, stream);
                try (var table = Dataset.create(allocator, stream, path.toString(), new WriteParams.Builder()
                        .withDataStorageVersion(WriteParams.LanceFileVersion.V2_0)
                        .withEnableStableRowIds(true).withMaxRowsPerFile(2).build())) {
                    assertThat(table.countRows()).isEqualTo(scores.size());
                }
            }
        }
        return path;
    }
}

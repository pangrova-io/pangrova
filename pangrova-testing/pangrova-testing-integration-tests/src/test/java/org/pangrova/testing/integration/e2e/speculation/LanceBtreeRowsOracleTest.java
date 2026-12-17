package org.pangrova.testing.integration.e2e.speculation;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.WriteParams;
import com.lancedb.lance.compaction.CompactionOptions;
import com.lancedb.lance.index.IndexParams;
import com.lancedb.lance.index.IndexType;
import com.lancedb.lance.index.scalar.ScalarIndexParams;
import com.lancedb.lance.ipc.ScanOptions;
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
import java.util.Optional;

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
            var snapshot = LanceBtreeRowsOracle.readSnapshot(path, 1, scores);
            assertThat(snapshot.rows()).containsOnlyKeys(scores.keySet());
            assertThat(snapshot.rows().values()).extracting(LanceBtreeRowsOracle.Row::stableId)
                    .doesNotHaveDuplicates();
            assertThat(snapshot.addresses()).containsOnlyKeys(scores.keySet());
            assertThat(snapshot.addresses().values()).doesNotHaveDuplicates();
            if (scores.size() > FIRST.size()) {
                // The second file has its own physical address high bits, not the stable row ID domain.
                assertThat(snapshot.addresses().get(3L)).isNotEqualTo(snapshot.rows().get(3L).stableId());
            }
        }
    }

    @Test
    void officialIndexedCompactionMovesPhysicalRowsAndKeepsTheOriginalSnapshot(@TempDir Path root)
            throws Exception {
        var path = write(root.resolve("indexed"), ALL);
        long beforeVersion;
        long afterVersion;
        LanceBtreeRowsOracle.Snapshot before;
        int fragments;
        try (var allocator = new RootAllocator(32L << 20); var table = Dataset.open(path.toString(), allocator)) {
            table.createIndex(List.of("score"), IndexType.BTREE, Optional.of("score_btree"),
                    IndexParams.builder().setScalarIndexParams(ScalarIndexParams.create("BTREE")).build(), false);
            beforeVersion = table.version();
            before = LanceBtreeRowsOracle.readSnapshot(path, beforeVersion, ALL);
            fragments = table.getFragments().size();
            assertThat(fragments).isGreaterThan(1);
            table.compact(CompactionOptions.builder().withTargetRowsPerFragment(32)
                    .withNumThreads(1).withDeferIndexRemap(false).build());
            afterVersion = table.version();
        }
        assertThat(afterVersion).isGreaterThan(beforeVersion);
        var after = LanceBtreeRowsOracle.readSnapshot(path, afterVersion, ALL);
        assertThat(after.rows()).isEqualTo(before.rows());
        assertThat(after.addresses().get(3L)).isNotEqualTo(before.addresses().get(3L));
        assertThat(LanceBtreeRowsOracle.readSnapshot(path, beforeVersion, ALL)).isEqualTo(before);
        try (var allocator = new RootAllocator(32L << 20);
                var indexed = Dataset.open(allocator, path.toString(),
                        new ReadOptions.Builder().setVersion(Math.toIntExact(afterVersion)).build());
                var scan = indexed.newScan(new ScanOptions.Builder().columns(List.of("id", "score"))
                        .filter("score = 30").build());
                var rows = scan.scanBatches()) {
            assertThat(indexed.getFragments()).hasSizeLessThan(fragments);
            assertThat(indexed.listIndexes()).contains("score_btree");
            assertThat(rows.loadNextBatch()).isTrue();
            assertThat(rows.getVectorSchemaRoot().getRowCount()).isOne();
            assertThat(((BigIntVector) rows.getVectorSchemaRoot().getVector("id")).get(0)).isEqualTo(3L);
            assertThat(((BigIntVector) rows.getVectorSchemaRoot().getVector("score")).get(0)).isEqualTo(30L);
            assertThat(rows.loadNextBatch()).isFalse();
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
